"""Fixed, read-only position slices and incident evidence."""
from copy import deepcopy
import unittest

from domains.control.contracts import digest
from domains.execution.exposure import assess_faults, risk_snapshot
from test_execution_admission import END, NOW, OPEN, SCOPE, START, book, sources


def position(qty, instrument="sec1", sid="L", restricted=0):
    return dict(instrument_id=instrument, strategy_id=sid, qty=qty, restricted_qty=restricted)


def quote(instrument="sec1", price=1000, **changes):
    row = dict(instrument_id=instrument, currency="USD", price_basis="raw", price_cents=price,
               listing_mic="XNAS", asset_class="common_stock", sector="software",
               source_ref="raw-" + instrument, version=1, observed_at="2025-03-10T13:59:50Z",
               available_at=NOW, received_at=NOW, valid_until=END, halted=False, volume_qty=1000,
               window_seconds=600, ask_cents=price + 1, bid_cents=price - 1)
    return {**row, **changes}


def health(**changes):
    plan = dict(owner="risk-desk", source_ref="incident-policy", effective_at=START,
                expires_at=END, action="pause_and_review", recovery="reconcile_and_review")
    row = dict(SCOPE, position_id="pos1", source_ref="monitor", available_at=NOW, valid_until=END,
               connected=True, data_fresh=True, stop=False, unknown_order_ids=[], plan=plan)
    return {**row, **changes}


def incident(row, account):
    return assess_faults(row, account=account, trusted={"health": digest(row), "account": digest(account)},
                         as_of=NOW)


def marked(account, *marks):
    data = sources([], account)
    del data["reports"]
    data["quotes"] = {m["instrument_id"]: m for m in marks}
    data["trusted"]["quotes"] = {key: digest(row) for key, row in data["quotes"].items()}
    return data


class Exposure(unittest.TestCase):
    def test_R09_ok(self):
        normal = incident(health(), book())
        self.assertFalse(normal["pause_new"])
        result = incident(health(connected=False, data_fresh=False, stop=True), book())
        self.assertTrue(result["pause_new"])
        self.assertEqual(result["issues"], ["DISCONNECTED", "STALE_DATA", "STOP_OR_UNKNOWN"])
        self.assertEqual((result["owner"], result["recovery"]), ("risk-desk", "reconcile_and_review"))

    def test_R09_error(self):
        for row in (None, health(plan=None), health(plan=dict(health()["plan"], expires_at=NOW))):
            result = incident(row, book(positions=[position(2)]))
            self.assertTrue(result["manual_review"])
            self.assertIsNone(result["action"])
            self.assertIn("MISSING_CONTINGENCY_PLAN", result["issues"])
            self.assertEqual(result["retained_positions"], [position(2)])

    def test_R09_acceptance(self):
        account = book(pending=[dict(order_id="old", status="unknown")], positions=[position(4)])
        result = incident(health(unknown_order_ids=["old", "timeout"], plan=None), account)
        self.assertEqual(result["query_order_ids"], ["old", "timeout"])
        self.assertTrue(result["pause_new"])
        self.assertNotIn("orders", result)
        self.assertEqual(result["retained_positions"], [position(4)])
        result["retained_positions"].clear()
        self.assertEqual(account["positions"], [position(4)])

    def test_stale_health_or_missing_signal_never_releases(self):
        for signal in [health(valid_until=NOW), health(connected=1), health(unknown_order_ids=None),
                       health(data_fresh=None), health(stop=None)]:
            with self.subTest(signal=signal):
                self.assertTrue(incident(signal, book())["pause_new"])
        self.assertEqual(incident(health(), book(pending=[dict(order_id="old", status="partial",
                                                              expires_at=NOW)]))["query_order_ids"], ["old"])

    def test_incident_revision_and_duplicate_ids(self):
        with self.assertRaisesRegex(ValueError, "FUTURE_HEALTH"):
            incident(health(available_at=END), book())
        with self.assertRaisesRegex(ValueError, "UNVERIFIED"):
            assess_faults(health(), account=book(), as_of=NOW,
                          trusted={"account": digest(book()), "health": digest(health(stop=True))})
        with self.assertRaisesRegex(ValueError, "DUPLICATE"):
            incident(health(unknown_order_ids=["id", "id"]), book())
        with self.assertRaisesRegex(ValueError, "RECOVERY"):
            incident(health(plan=dict(health()["plan"], action="liquidate")), book())

    def test_R10_ok(self):
        data = marked(book(positions=[position(4)], cash_cents=95900, nav_cents=99900), quote())
        result = risk_snapshot(**data)
        self.assertEqual(result["status"], "ok")
        self.assertEqual(result["nav_cents"], 99900)
        self.assertEqual(result["covered"][0]["value_cents"], 4000)
        self.assertFalse(result["review_required"])
        self.assertEqual(result["breaches"], [])
        self.assertEqual(result, risk_snapshot(**deepcopy(data)))

    def test_R10_error(self):
        data = marked(book(positions=[position(4), position(1, "sec2")], cash_cents=95000,
                           nav_cents=None, peak_nav_cents=None), quote())
        result = risk_snapshot(**data)
        self.assertEqual(result["status"], "partial")
        self.assertEqual(result["uncovered"], [dict(instrument_id="sec2", strategy_id="L", qty=1,
                                                    reason="MISSING_QUOTE")])
        self.assertTrue(result["review_required"])
        self.assertIsNone(result["breaches"])
        self.assertIsNone(result["nav_cents"])
        self.assertEqual(result["covered"][0]["value_cents"], 4000)

    def test_R10_acceptance(self):
        # Confirmed four, still six pending. No order or fill is executed here.
        account = book(version=2, position_id="pos2", as_of=NOW, available_at=NOW,
                       positions=[position(4)], pending=[dict(order_id="p", remaining_qty=6)],
                       cash_cents=96000, settled_cents=96000, frozen_cents=6000, available_cents=90000)
        plan = dict(SCOPE, as_of=OPEN, account_version=1,
                    projected=dict(positions=[dict(strategy_id="L", instrument_id="sec1", qty=10)]))
        for marks in ([quote()], []):
            data = marked(account, *marks)
            data["trusted"]["plan"] = digest(plan)
            result = risk_snapshot(planned=plan, **data)
            self.assertEqual(result["positions"][0]["qty"], 4)
            self.assertEqual(result["deviations"][0]["delta_qty"], -6)
            if marks:
                self.assertEqual(result["covered"][0]["value_cents"], 4000)
            else:
                self.assertEqual(result["status"], "partial")
                self.assertEqual(result["uncovered"][0]["qty"], 4)

    def test_partial_on_stale_unavailable_or_untrusted_prices(self):
        for row in [quote(price_basis="adjusted"), quote(received_at=END), quote(valid_until=NOW),
                    quote(observed_at="2025-03-10T13:59:00Z"), quote(sector=None), quote(version=0)]:
            result = risk_snapshot(**marked(book(positions=[position(1)], cash_cents=99000), row))
            self.assertEqual(result["status"], "partial")
        data = marked(book(positions=[position(1)], cash_cents=99000), quote())
        data["quotes"]["sec1"]["version"] = 2
        self.assertIn("UNVERIFIED", risk_snapshot(**data)["uncovered"][0]["reason"])

    def test_real_breach_and_drawdown_actions_and_exact_margin(self):
        data = marked(book(positions=[position(5)], cash_cents=75000, nav_cents=80000), quote())
        p = data["policies"][0]
        p["account_limits"]["max_position_bps"] = 624
        data["trusted"]["policies"]["L"] = digest(p)
        result = risk_snapshot(**data)
        self.assertEqual(result["status"], "breach")
        findings = {row["kind"]: row for row in result["breaches"]}
        self.assertEqual(findings["position"]["headroom_cents"], -8)
        self.assertEqual(findings["drawdown"]["observed_bps"], 2000)
        self.assertEqual(findings["drawdown"]["action"], "pause_and_review")

    def test_reconciliation_identity_and_version_fail_closed(self):
        for change in [dict(status="pending"), dict(positions=[position(3), position(3)]),
                       dict(nav_cents=0), dict(positions=[position(1, sid="other")]),
                       dict(positions=[position(1)]), dict(available_at=END)]:
            with self.subTest(change=change), self.assertRaises(ValueError):
                risk_snapshot(**marked(book(**change), quote()))
        data = marked(book(), quote())
        data["account"]["version"] = 2
        with self.assertRaisesRegex(ValueError, "REVISED"):
            risk_snapshot(**data)
