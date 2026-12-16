"""Handwritten JSON examples. Pins here stand in for independent host reads."""
import unittest
from copy import deepcopy

from domains.control.contracts import digest
from domains.execution.admission import admit_order, normalize_order, select_policy
from domains.execution.orders import risk_order


START = "2025-03-10T12:00:00Z"
DECISION = "2025-03-10T13:00:00Z"
OPEN = "2025-03-10T09:30:00-04:00"
NOW = "2025-03-10T14:00:00Z"
END = "2025-03-10T20:00:00Z"
SCOPE = dict(account_id="account1", mode="trial", currency="USD")


def policy(sid="L", **changes):
    limits = dict(max_order_qty=100, max_positions=5, max_position_bps=10000, max_sector_bps=10000,
                  max_asset_bps=10000, max_gross_bps=10000, max_drawdown_bps=1500,
                  limit_action="block_new", drawdown_action="pause_and_review")
    record = dict(SCOPE, strategy_id=sid, strategy_version=1, config_id="config-" + sid, version=1,
                  source_ref="portal-" + sid, confirmation_ref="decision-" + sid, supersedes=None,
                  status="effective", confirmed_at=START, effective_at=START, available_at=START,
                  expires_at=END, strategy_limits=limits.copy(), account_limits=limits,
                  max_quote_age_seconds=60, window_seconds=600, participation_bps=1000,
                  max_spread_bps=50, max_deviation_bps=100)
    return {**record, **changes}


def book(**changes):
    record = dict(SCOPE, position_id="pos1", version=1, status="reconciled", source_ref="book1",
                  as_of=OPEN, available_at=OPEN, valid_until=END, positions=[], pending=[],
                  cash_cents=100000, settled_cents=100000, unsettled_cents=0, frozen_cents=0,
                  available_cents=100000, nav_cents=100000, peak_nav_cents=100000,
                  strategy_ids=["L"], submitted_order_ids=[])
    return {**record, **changes}


def order(sid="L", instrument="sec1", **changes):
    key = sid + "-" + instrument
    row = dict(SCOPE, order_id="order-" + key, run_id="run1", target_id="target-" + sid,
               strategy_id=sid, strategy_version=1, instrument_id=instrument, config_id="config-" + sid,
               position_id="pos1", account_version=1, judgment_id="judgment-" + key, judgment_version=1,
               report_ref="report-" + key, order_type="LIMIT", side="BUY", price_cents=1000,
               limit_price_cents=1000, qty=10, fee_cents=0, decision_at=DECISION,
               earliest_execution_at=OPEN, valid_until=END)
    return {**row, **changes}


def report(row):
    keys = ("run_id order_id target_id account_id mode currency strategy_id strategy_version config_id "
            "position_id instrument_id judgment_id judgment_version side")
    return dict({k: row[k] for k in keys.split()}, source_ref=row["report_ref"], status="active",
                purpose="pretrade", published_at=START, available_at=START, received_at=START,
                route="research", judgment_ref=digest(row["judgment_id"]) if row["judgment_id"] else None,
                score_ref=None,
                valid_until=END, price_cents=row["limit_price_cents"], max_qty=row["qty"])


def sources(orders, account):
    policies = [policy(sid, mode=account["mode"]) for sid in account["strategy_ids"]]
    reports = {row["report_ref"]: report(row) for row in orders}
    return dict(account=account, policies=policies, reports=reports, as_of=NOW,
                trusted=dict(account=digest(account),
                             policies={row["strategy_id"]: digest(row) for row in policies},
                             active_refs={r["judgment_ref"]: END for r in reports.values() if r["judgment_ref"]},
                             reports={key: digest(row) for key, row in reports.items()}))


class Admission(unittest.TestCase):
    def setUp(self):
        self.row = order()
        self.data = sources([self.row], book())
        self.active = self.data["policies"][0]
        self.report = self.data["reports"][self.row["report_ref"]]

    def select(self, *history):
        return select_policy(list(history), account=self.data["account"], strategy_id="L",
                             trusted=self.data["trusted"], as_of=NOW)

    def test_R01_ok(self):
        self.assertEqual(self.select(policy("S"), self.active), self.active)
        del self.active["account_limits"]["limit_action"]
        with self.assertRaisesRegex(ValueError, "limit_action"):
            self.select(self.active)

    def test_R01_error(self):
        for changes, reason in [(dict(expires_at=NOW), "EXPIRED"), (dict(confirmed_at=OPEN), "LATE"),
                                (dict(confirmation_ref="fake"), "UNVERIFIED"),
                                (dict(status="withdrawn"), "WITHDRAWN")]:
            with self.subTest(reason=reason), self.assertRaisesRegex(ValueError, reason):
                self.select(policy(**changes))

    def test_R01_acceptance(self):
        draft = policy(config_id="draft", status="draft", effective_at=None)
        self.assertEqual(self.select(draft, self.active)["config_id"], "config-L")
        with self.assertRaisesRegex(ValueError, "POLICY_CONFLICT: config-L, second"):
            self.select(self.active, policy(config_id="second", effective_at="2025-03-10T08:00:00-04:00"))

    def test_no_revival_after_revision_or_withdrawal(self):
        current = policy(config_id="new", version=2, supersedes="config-L", effective_at=DECISION)
        self.data["trusted"]["policies"]["L"] = digest(current)
        self.assertEqual(self.select(current, self.active), current)
        for change in [dict(status="withdrawn"), dict(expires_at=NOW), dict(supersedes="other"),
                       dict(version=1), dict(config_id="config-L")]:
            with self.subTest(change=change), self.assertRaises(ValueError):
                self.select(self.active, dict(current, **change))

    def test_future_changes_invisible_and_no_default_policies(self):
        future = policy(config_id="new", version=2, effective_at=END)
        self.assertEqual(self.select(self.active, future), self.active)
        for row in [future, policy(mode="paper_simulation"), policy(account_id="other"),
                    policy(strategy_limits=dict(self.active["strategy_limits"], limit_action="liquidate")),
                    policy(participation_bps=10001), policy(max_quote_age_seconds=True)]:
            with self.assertRaises(ValueError):
                self.select(row)

    def test_R02_ok(self):
        for mode in ("trial", "paper_simulation", "actual_planning"):
            row = order(mode=mode)
            self.assertEqual(normalize_order(row, account=book(mode=mode)), row)

    def test_R02_error(self):
        for change in [dict(qty=True), dict(qty=0), dict(qty=1.1), dict(price_cents=float("nan")),
                       dict(price_cents="100"), dict(fee_cents=-1), dict(currency="AUD"),
                       dict(instrument_id=""), dict(side="HOLD"), dict(order_type="MARKET"),
                       dict(mode="live"), dict(decision_at=OPEN), dict(fee_cents=None), dict(extra="x")]:
            with self.subTest(change=change), self.assertRaises(ValueError):
                normalize_order(order(**change), account=book())

    def test_R02_acceptance(self):
        with self.assertRaisesRegex(ValueError, "INTEGER"):
            normalize_order(order(qty=-1), account=book())
        with self.assertRaisesRegex(ValueError, "SCOPE"):
            normalize_order(order(mode="paper_simulation"), account=book(mode="actual_planning"))

    def test_R03_ok(self):
        frozen = deepcopy(self.data)
        result = admit_order(self.row, **self.data)
        self.assertEqual(result["status"], "admitted_for_checks")
        self.assertEqual(result["report_sha256"], digest(self.report))
        self.assertFalse(result["execution_eligible"])
        result["policy"]["account_limits"].clear()
        self.assertEqual(self.data, frozen)

    def test_R03_error(self):
        self.data["reports"][self.row["report_ref"]] = {"approved": True}
        with self.assertRaisesRegex(ValueError, "MISSING"):
            admit_order(self.row, **self.data)
        with self.assertRaisesRegex(ValueError, "UNVERIFIED"):
            admit_order(self.row, **dict(sources([self.row], book()), trusted={"approved": True}))

    def test_R03_acceptance(self):
        self.report["strategy_id"] = "S"
        self.data["trusted"]["reports"][self.row["report_ref"]] = digest(self.report)
        with self.assertRaisesRegex(ValueError, "SCOPE_OR_VERSION"):
            admit_order(self.row, **self.data)

    def test_no_use_after_revision_wrong_purpose_or_late_receipt(self):
        for change in [dict(purpose="research"), dict(status="withdrawn"), dict(valid_until=NOW),
                       dict(judgment_version=2), dict(price_cents=999), dict(max_qty=9),
                       dict(received_at=OPEN), dict(published_at="2025-03-10T10:00:00")]:
            revised = dict(self.report, **change)
            self.data["reports"][self.row["report_ref"]] = revised
            self.data["trusted"]["reports"][self.row["report_ref"]] = digest(revised)
            with self.subTest(change=change), self.assertRaises(ValueError):
                admit_order(self.row, **self.data)

    def test_bound_to_independently_read_content(self):
        self.report["max_qty"] = 20
        with self.assertRaisesRegex(ValueError, "REPORTS_UNVERIFIED"):
            admit_order(self.row, **self.data)

    def test_risk_order_projection_for_each_route(self):
        for route, side in [("manual", "BUY"), ("quant", "BUY"), ("joint", "BUY"),
                            ("research", "BUY"), ("research", "SELL"), ("joint", "SELL")]:
            with self.subTest(route=route, side=side):
                intent = order(mode="paper_simulation", side=side)
                source = "manual" if route == "manual" else "target"
                card = side == "BUY" and route in ("joint", "research")
                score = side == "BUY" and route in ("joint", "quant")
                if not card:
                    intent.update(judgment_id=None, judgment_version=None)
                intent.pop("order_id")
                intent.update(decision_id=intent.pop("target_id"), route=route, source=source,
                              judgment_ref=digest("card") if card else None,
                              score_ref=digest("score") if score else None,
                              schema_version="1.0.0", policy_id="policy", as_of=OPEN,
                              status="risk_required", execution_eligible=False, source_ref="origin",
                              source_sha256=digest("source"), snapshot_sha256=digest("book"))
                key = ["account1", "paper_simulation", source, "target-L"]
                intent["intent_id"] = digest(key + (["L", "sec1"] if source == "target" else []))
                row = risk_order(dict(intent, sha256=digest(intent)))
                data = sources([row], book(mode="paper_simulation"))
                proof = data["reports"][row["report_ref"]]
                proof.update(route=route, score_ref=intent["score_ref"], judgment_ref=intent["judgment_ref"])
                data["trusted"]["reports"][row["report_ref"]] = digest(proof)
                data["trusted"]["active_refs"] = {digest("card"): END, digest("score"): END}
                checked = admit_order(row, **data)
                self.assertEqual(checked["route"], route)
                self.assertEqual(checked["order"]["judgment_id"], intent["judgment_id"])
                self.assertEqual(checked["score_ref"], intent["score_ref"])

    def test_no_missing_or_half_bound_dependencies(self):
        for key in ("judgment_id", "judgment_version"):
            with self.assertRaisesRegex(ValueError, "UNBOUND"):
                normalize_order(order(**{key: None}), account=book())
        for route, has_card, score, reason in [
                ("research", False, None, "MISSING_JUDGMENT"), ("joint", False, digest("s"), "MISSING_JUDGMENT"),
                ("quant", False, None, "MISSING_SCORE"), ("joint", True, None, "MISSING_SCORE"),
                ("quant", False, digest("s"), "WITHDRAWN"), ("manual", False, None, "MANUAL_MODE")]:
            row = order() if has_card else order(judgment_id=None, judgment_version=None)
            data = sources([row], book())
            proof = data["reports"][row["report_ref"]]
            proof.update(route=route, score_ref=score)
            data["trusted"]["reports"][row["report_ref"]] = digest(proof)
            data["trusted"]["active_refs"][digest("s")] = NOW
            with self.subTest(route=route, reason=reason), self.assertRaisesRegex(ValueError, reason):
                admit_order(row, **data)

    def test_report_cannot_be_reused_for_another_order(self):
        with self.assertRaisesRegex(ValueError, "SCOPE"):
            admit_order(order(order_id="other"), **self.data)
