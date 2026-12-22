"""Fixed offline policy scenarios. All human-source receipts are test doubles."""
import hashlib
import json
import sqlite3
import unittest

from domains.investment import policy
from domains.control import authority, contracts


T0 = "2024-01-02T09:00:00-05:00"
T1 = "2024-01-02T09:10:00-05:00"
T2 = "2024-01-02T09:20:00-05:00"
T3 = "2024-01-02T09:30:00-05:00"
T4 = "2024-01-02T09:40:00-05:00"
T5 = "2024-01-02T10:00:00-05:00"
LONG = "2024-06-28T16:00:00-04:00"

LIMITS = dict(max_order_qty="100", max_positions=10, max_position_pct="12.5",
              max_gross_exposure_pct="85", max_drawdown_pct="9",
              limit_action="block_new", drawdown_action="pause_and_review")


def _row_cursor(db):
    cursor = db.cursor()
    cursor.row_factory = sqlite3.Row
    return cursor


def _grant(db, draft, ref, claims, at, **changes):
    authority.install(db)
    record = dict(actor="owner-A", decision_id="fixture-" + ref, revision=1,
                  subject=draft["account_id"], scope="policy." + claims["action"],
                  object_id=draft["portfolio_id"], object_version=draft["sha256"],
                  currency=draft["currency"], max_minor=0, disposition="grant",
                  issued_at=claims["issued_at"], valid_from=claims["effective_at"],
                  expires_at="2030-01-01T00:00:00Z", source_sha256=claims["source_sha256"]) | changes
    return authority.import_verified_decision(_row_cursor(db), ref, now=at, verifier={ref: record}.get)


def _source(db, ref="user-record:12", *, original="保留应急资金。", received=T0, sent=T0,
            delivered=True, packet_changes=None, **changes):
    contracts.install(db)
    doc = dict(principle_id="cash", owner="owner-A", original=original, scenario="账户规划",
               source_ref=ref, version="original-v1", available_at=T0)
    doc.update(changes)
    route = dict(transfer_id="transfer/" + ref, receipt_id="in/" + ref)
    data = dict(snapshot_id="principle/cash", rule_version="investment.principle.v1",
                available_at=T0, records_digest=contracts.digest(doc))
    packet = dict(schema_version=contracts.VERSION, object_type="DataSnapshot", sender="05",
                  receiver="01", as_of=T0, source_ref=ref, run_id="source/" + ref,
                  transfer_id=route["transfer_id"], data=data)
    message = contracts.handle(_row_cursor(db), "send", packet | (packet_changes or {}), now=sent)
    if delivered:
        contracts.handle(_row_cursor(db), "receive", dict(route, receiver="01", packet=message["packet"]), now=received)
    return doc | route


class InvestmentPolicyTests(unittest.TestCase):
    def setUp(self):
        self.db = sqlite3.connect(":memory:")
        self.addCleanup(self.db.close)
        self.db.execute("PRAGMA temp_store=MEMORY")
        policy.install(self.db)
        self.receipts = {}

    def portfolio(self, key="pf", **changes):
        fields = dict(display_name="Growth", purpose="long horizon", owner="owner-A",
                      strategy_id="value", account_alias="acct-A", capacity_ref="cap-A",
                      mode="actual_planning", recorded_at=T0)
        return policy.register_portfolio(self.db, key, **(fields | changes))

    def goal(self, key="pf", path="value", **changes):
        fields = dict(lookback="12 months excluding latest month", valid_until=LONG, review_at=LONG,
                      review_condition="cash needs change", liquidity_needed_at=LONG,
                      fund_use="long term", budget="3000.10", currency="USD",
                      risk_preference="preserve liquidity", payoff_horizon="6 months",
                      review_interval="monthly", recorded_at=T0)
        return policy.save_goal(self.db, key, "security-A", path, 1, **(fields | changes))

    def principle(self, version=1, **changes):
        fields = dict(original="保留应急资金。", sources=["user-record:12"], scenario="账户规划",
                      interpretation="单列现金需求", recorded_at=T0)
        evidence = {"user-record:12": _source(self.db)}
        return policy.save_principle(self.db, "cash", version, verifier=evidence.get, **(fields | changes))

    def draft(self, revision=1, **changes):
        fields = dict(recorded_at=T1, source_ref="form:1", goals=[("security-A", "value", 1)],
                      scope="nasdaq_common_stock", benchmark="Nasdaq Composite total return",
                      currency="USD", budget="3000.10", cash_requirement="100.00",
                      risk_preference="preserve liquidity", soft_preferences=["lower turnover"],
                      account_limits=LIMITS, strategy_limits=LIMITS)
        return policy.save_draft(self.db, "pf", revision, **(fields | changes))

    def prepared(self, **changes):
        self.portfolio()
        self.goal()
        return self.draft(**changes)

    def decision(self, draft, ref="fixed-confirm-1", action="confirm", at=T2, **changes):
        # Freeze the exact displayed record independently of the returned digest.
        visible = dict(draft)
        del visible["sha256"]
        body = json.dumps(visible, ensure_ascii=False, sort_keys=True, separators=(",", ":"))
        self.receipts[ref] = dict(actor="owner-A", portfolio_id="pf", draft_revision=draft["revision"],
                                  draft_sha256=hashlib.sha256(body.encode()).hexdigest(), action=action,
                                  issued_at=at, effective_at=at,
                                  source_sha256=hashlib.sha256(ref.encode()).hexdigest()) | changes
        self.db.execute("SAVEPOINT test_decision")
        try:
            _grant(self.db, draft, ref, self.receipts[ref], at)
            return policy.import_decision(self.db, ref, recorded_at=at, verifier=self.receipts.get)
        except BaseException:
            self.db.execute("ROLLBACK TO test_decision")
            raise
        finally:
            self.db.execute("RELEASE test_decision")

    def state(self, at=T5):
        return policy.policy_at(self.db, "pf", as_of=at, read_at=T5)


    def test_policy_rejects_reversed_decision_history_at_registration(self):
        draft = self.prepared()
        claims = dict(actor="owner-A", portfolio_id="pf", draft_revision=draft["revision"],
                      draft_sha256=draft["sha256"], action="confirm", issued_at=T2, effective_at=T2,
                      source_sha256="b" * 64)
        _grant(self.db, draft, "previous", claims, T4, decision_id="policy", source_sha256="a" * 64)
        _grant(self.db, draft, "second", claims, T3, decision_id="policy", revision=2)
        for cutoff in (T3, T5):
            with self.subTest(cutoff=cutoff), self.assertRaises(PermissionError):
                policy.import_decision(self.db, "second", recorded_at=cutoff, verifier={"second": claims}.get)
        self.assertIsNone(self.state()["effective"])

    def test_S01_01_ok(self):
        self.principle()
        self.principle(2, interpretation="流动性先于新增风险", recorded_at=T1)
        current = policy.principle_at(self.db, "cash", T2)
        self.assertEqual((current["revision"], current["original"], current["sources"], current["scenario"]),
                         (2, "保留应急资金。", ["user-record:12"], "账户规划"))
        self.assertEqual(policy.principle_diff(self.db, "cash", 1, 2),
                         {"interpretation": ("单列现金需求", "流动性先于新增风险")})

    def test_S01_01_error(self):
        self.principle(original="留一些", sources=["note-A", "note-B"],
                       interpretation=None, questions=["两处现金用途互相冲突"])
        item = policy.principle_at(self.db, "cash", T1)
        self.assertEqual((item["status"], item["original"], item["interpretation"]),
                         ("pending_explanation", "留一些", None))
        self.assertIn("两处现金用途互相冲突", item["questions"])
        draft = self.prepared(principles=[("cash", 1)])
        self.assertIn("principle:cash", draft["missing"])
        with self.assertRaisesRegex(ValueError, "principle:cash"):
            self.decision(draft)

    def test_S01_01_acceptance(self):
        self.principle()
        self.principle(2, interpretation="留足已登记现金", recorded_at=T2)
        before = policy.principle_at(self.db, "cash", T1)
        self.assertEqual((before["original"], before["interpretation"]), ("保留应急资金。", "单列现金需求"))
        self.assertEqual(policy.principle_diff(self.db, "cash", 1, 2)["interpretation"],
                         ("单列现金需求", "留足已登记现金"))

    def test_S01_02_ok(self):
        self.portfolio()
        self.goal(liquidity_needed_at=T4, risk_preference=None)
        [goal] = policy.goals_at(self.db, "pf", "security-A", T2)
        self.assertEqual(goal["conflicts"], ["funds_needed_before_opportunity_end"])
        self.assertEqual(goal["missing"], ["risk_preference"])
        self.assertEqual((goal["payoff_horizon"], goal["review_interval"]), ("6 months", "monthly"))
        self.assertCountEqual(goal["user_decisions"], ["risk_preference", "funds_needed_before_opportunity_end"])
        self.assertNotEqual(goal["lookback"], goal["valid_until"])
        self.assertIsNone(goal["risk_preference"])

    def test_S01_02_error(self):
        self.portfolio()
        goal = policy.save_goal(self.db, "pf", "security-A", "short_term", 1, recorded_at=T0)
        for key in ("lookback", "valid_until", "review_at", "review_condition", "budget", "currency", "risk_preference"):
            self.assertIn(key, goal["missing"])
            self.assertIsNone(goal[key])
        self.assertEqual(policy.goals_at(self.db, "pf", "security-A", T5)[0]["review_due"], [])

    def test_S01_02_acceptance(self):
        self.portfolio()
        self.portfolio("sandbox", mode="trial")
        self.goal()
        self.goal(path="short_term", valid_until=T3, review_at=T4)
        self.goal("sandbox", budget="100.01")
        at_expiry = policy.goals_at(self.db, "pf", "security-A", T3)
        self.assertEqual([(r["path"], r["review_due"]) for r in at_expiry],
                         [("value", []), ("short_term", ["valid_until"])])
        self.assertEqual((at_expiry[0]["mode"], at_expiry[0]["budget"]), ("actual_planning", "3000.10"))
        [trial] = policy.goals_at(self.db, "sandbox", "security-A", T3)
        self.assertEqual((trial["mode"], trial["budget"]), ("trial", "100.01"))

    def test_S01_03_ok(self):
        self.principle()
        draft = self.prepared(budget=None, benchmark=None, principles=[("cash", 1)])
        self.assertEqual((draft["portfolio_id"], draft["revision"], draft["event"]), ("pf", 1, "draft"))
        self.assertCountEqual(draft["missing"], ["budget", "benchmark"])
        self.assertEqual(draft["principles"][0][:2], ["cash", 1])
        self.assertEqual(draft["strategy_limits"], LIMITS)
        self.assertEqual(draft["soft_preferences"], ["lower turnover"])
        self.assertIsNone(self.state()["configuration"])

    def test_S01_03_error(self):
        draft = self.prepared(strategy_limits=dict(LIMITS, max_drawdown_pct=None))
        with self.assertRaisesRegex(ValueError, "strategy_limits.max_drawdown_pct"):
            self.decision(draft)
        self.assertIsNone(self.state()["latest_draft"]["strategy_limits"]["max_drawdown_pct"])
        self.assertEqual(self.state()["risk_status"], "missing_configuration")

    def test_S01_03_acceptance(self):
        first = self.prepared()
        self.decision(first)
        self.draft(3, budget="5000.00", recorded_at=T3, strategy_limits={})
        state = self.state()
        self.assertEqual(state["configuration"]["sha256"], first["sha256"])
        self.assertEqual(state["configuration"]["budget"], "3000.10")
        self.assertEqual(state["latest_draft"]["budget"], "5000.00")
        self.assertIn("strategy_limits.max_positions", state["latest_draft"]["missing"])
        with self.assertRaisesRegex(ValueError, "missing configuration"):
            self.decision(state["latest_draft"], ref="missing-limits", at=T4)

    def test_S01_04_ok(self):
        first = self.prepared()
        self.decision(first)
        second = self.draft(3, budget="1200", recorded_at=T3)
        self.decision(second, ref="decision-2", at=T4)
        self.assertEqual(self.state(T3)["effective"]["budget"], "3000.10")
        self.assertEqual(self.state(T4)["effective"]["budget"], "1200")
        self.assertEqual([row["event"] for row in self.state()["history"]],
                         ["draft", "confirm", "draft", "confirm"])
        self.assertEqual(self.state()["history"][-1]["source_ref"], "decision-2")

    def test_S01_04_error(self):
        first = self.prepared()
        with self.assertRaises(PermissionError):
            policy.import_decision(self.db, "self-report", recorded_at=T2, verifier={"confirmed": True}.get)
        with self.assertRaises(PermissionError):
            self.decision(first, actor="other-owner")
        with self.assertRaises(PermissionError):
            self.decision(first, draft_sha256="0" * 64)
        self.draft(2, recorded_at=T2)
        with self.assertRaisesRegex(ValueError, "stale"):
            self.decision(first, at=T3)
        self.assertEqual(self.state()["status"], "draft")
        self.assertEqual(len(self.state()["history"]), 2)

    def test_S01_04_acceptance(self):
        first = self.prepared()
        self.decision(first)
        self.draft(3, budget="111", recorded_at=T3)
        self.assertEqual(self.state(T3)["effective"]["revision"], 1)
        self.decision(first, ref="withdraw-v1", action="withdraw", at=T4)
        self.assertEqual(self.state()["status"], "withdrawn")
        self.assertIsNone(self.state()["configuration"])
        self.assertEqual(self.state(T3)["effective"]["revision"], 1)

    def test_S01_09_ok(self):
        self.portfolio()
        self.portfolio("p2", strategy_id="short_term")
        members = policy.account_members(self.db, owner="owner-A", account_alias="acct-A",
                                         capacity_ref="cap-A", mode="actual_planning", as_of=T0)
        self.assertCountEqual([(m["key"], m["strategy_id"], m["capacity_ref"]) for m in members],
                              [("pf", "value", "cap-A"), ("p2", "short_term", "cap-A")])

    def test_S01_09_error(self):
        self.portfolio(account_alias=None, capacity_ref=None)
        self.assertIsNone(policy.portfolio_at(self.db, "pf", T1)["account_alias"])
        with self.assertRaises(TypeError):
            self.portfolio("invalid", api_secret="dummy")
        with self.assertRaises(ValueError):
            self.portfolio("invalid", account_alias="alias?password=dummy")
        with self.assertRaises(ValueError):
            self.portfolio("invalid", account_alias=None)
        self.goal()
        draft = self.draft()
        self.assertIn("account_binding", draft["missing"])
        self.assertEqual(policy.account_members(self.db, owner="owner-A", account_alias="acct-A",
                         capacity_ref="cap-A", mode="actual_planning", as_of=T3), [])
        self.assertNotIn("dummy", str(self.db.execute("SELECT body FROM inv_policy_record").fetchall()))

    def test_S01_09_acceptance(self):
        self.portfolio()
        self.portfolio("trial", account_alias="acct-B", strategy_id="short_term", mode="trial")
        self.portfolio("unbound", capacity_ref=None)
        self.portfolio("other-capacity", capacity_ref="cap-B")
        self.portfolio("other-owner", owner="owner-B")
        self.portfolio("paper", mode="paper_simulation")
        for alias, mode, expected in (("acct-A", "actual_planning", "pf"), ("acct-B", "trial", "trial"),
                                      ("acct-A", "paper_simulation", "paper")):
            [member] = policy.account_members(self.db, owner="owner-A", account_alias=alias,
                                              capacity_ref="cap-A", mode=mode, as_of=T0)
            self.assertEqual((member["key"], member["display_name"]), (expected, "Growth"))

    def test_late_import_exclusive_expiry_and_real_read_clock(self):
        draft = self.prepared(expires_at=T4)
        self.decision(draft, at=T3, issued_at=T2, effective_at=T2)
        self.assertEqual(self.state(T2)["status"], "draft")
        state = self.state("2024-01-02T14:30:00Z")
        self.assertEqual((state["status"], state["read_at"]), ("effective", T5))
        self.assertEqual(self.state(T4)["status"], "expired")
        with self.assertRaises(ValueError):
            policy.policy_at(self.db, "pf", as_of=T4, read_at=T3)

    def test_scheduled_confirmation_and_withdrawal(self):
        first = self.prepared()
        self.decision(first, effective_at=T3)
        self.assertIsNone(self.state(T2)["effective"])
        self.decision(first, ref="revoke", action="withdraw", at=T3, effective_at=T5)
        self.assertEqual(self.state(T4)["status"], "effective")
        self.assertEqual(self.state(T5)["status"], "withdrawn")

    def test_confirmation_of_trial_cannot_supply_formal_configuration(self):
        for mode in ("trial", "paper_simulation"):
            with self.subTest(mode=mode):
                self.portfolio(mode=mode)
                self.goal()
                draft = self.draft()
                self.decision(draft)
                self.assertEqual(self.state()["effective"]["mode"], mode)
                self.assertIsNone(self.state()["configuration"])
                self.db.rollback()

    def test_decimal_and_hard_limit_boundaries(self):
        self.portfolio()
        self.goal()
        for changes in ({"budget": 0.1}, {"budget": "1e4"}, {"budget": "0"}, {"budget": "NaN"},
                        {"strategy_limits": dict(LIMITS, max_positions=True)},
                        {"strategy_limits": dict(LIMITS, max_drawdown_pct="100.000001")},
                        {"strategy_limits": dict(LIMITS, limit_action="liquidate")},
                        {"recorded_at": "2024-01-02T09:10:00"}):
            with self.subTest(changes=changes), self.assertRaises(ValueError):
                self.draft(**changes)
        draft = self.draft(strategy_limits=dict(LIMITS, max_drawdown_pct="100.000000", max_positions=0))
        self.assertEqual(draft["strategy_limits"]["max_positions"], 0)

    def test_duplicate_conflict_rollback_and_read_only_query(self):
        first = self.prepared()
        self.assertEqual(self.draft(), first)
        with self.assertRaisesRegex(ValueError, "conflicting"):
            self.draft(budget="33")
        self.decision(first)
        policy.import_decision(self.db, "fixed-confirm-1", recorded_at=T5, verifier=self.receipts.get)
        self.assertTrue(self.db.in_transaction)
        self.assertEqual(len(self.state()["history"]), 2)
        self.db.rollback()
        self.db.execute("PRAGMA query_only=ON")
        self.assertEqual(self.state()["history"], [])
        self.assertFalse(self.db.in_transaction)

    def test_cancel_scheduled_replacement_and_reject_stale_withdrawal(self):
        first = self.prepared()
        self.decision(first)
        second = self.draft(3, recorded_at=T3)
        self.decision(second, ref="future", at=T3, effective_at=T5)
        self.decision(second, ref="cancel", action="withdraw", at=T4)
        self.assertEqual(self.state(T5)["effective"]["revision"], 1)
        third = self.draft(6, recorded_at=T5)
        self.decision(third, ref="new", at=T5)
        with self.assertRaisesRegex(ValueError, "not current"):
            self.decision(first, ref="stale-withdrawal", action="withdraw", at=T5)
        self.assertEqual(self.state(T5)["effective"]["revision"], 6)

    def test_future_or_foreign_inputs_cannot_bind_policy(self):
        self.portfolio()
        self.goal(recorded_at=T3)
        with self.assertRaisesRegex(ValueError, "not yet visible"):
            self.draft()
        self.portfolio("unrelated")
        with self.assertRaisesRegex(ValueError, "unknown record"):
            policy.save_draft(self.db, "unrelated", 1, source_ref="user:1", recorded_at=T4,
                              goals=[("security-A", "value", 1)])
        self.assertEqual(self.state()["status"], "missing")

    def test_replacement_cancelled_at_its_effective_instant(self):
        self.decision(self.prepared())
        second = self.draft(3, recorded_at=T3)
        self.decision(second, ref="future", at=T3, effective_at=T5)
        self.decision(second, ref="cancel", action="withdraw", at=T4, effective_at=T5)
        self.assertEqual(self.state(T5)["configuration"]["revision"], 1)

    def test_withdraw_after_activation_in_same_clock_tick_does_not_revive_old_policy(self):
        self.decision(self.prepared())
        second = self.draft(3, recorded_at=T3, budget="1200")
        self.decision(second, ref="second", at=T4)
        self.assertEqual(self.state(T4)["configuration"]["revision"], 3)
        self.decision(second, ref="withdraw", action="withdraw", at="2024-01-02T14:40:00Z")
        self.assertEqual(self.state(T3)["configuration"]["revision"], 1)
        self.assertIsNone(self.state(T4)["configuration"])
        self.assertEqual(self.state(T5)["status"], "withdrawn")

    def test_decision_retry_cannot_read_a_later_import(self):
        first = self.prepared()
        self.decision(first, at=T4, issued_at=T2, effective_at=T2)
        with self.assertRaises(ValueError):
            policy.import_decision(self.db, "fixed-confirm-1", recorded_at=T3, verifier=self.receipts.get)
        self.assertEqual(self.state(T3)["status"], "draft")

    def test_policy_keeps_unanswered_and_conflicting_goal_fields_pending(self):
        for field, value in (("risk_preference", None), ("currency", "AUD")):
            with self.subTest(field=field):
                self.portfolio()
                self.goal(**{field: value})
                draft = self.draft()
                self.assertIn("goal:security-A:value." + field, draft["missing"])
                with self.assertRaisesRegex(ValueError, "missing configuration"):
                    self.decision(draft)
                self.assertIsNone(self.state()["configuration"])
            self.db.rollback()

    def test_policy_cannot_confirm_ambiguous_goal_or_principle_bindings(self):
        for changes in (dict(goals=[("security-A", "value", 1)] * 2),
                        dict(principles=[("cash", 1)] * 2)):
            with self.subTest(changes=changes):
                self.principle()
                self.portfolio()
                self.goal()
                with self.assertRaisesRegex(ValueError, "duplicate"):
                    self.draft(**changes)
                self.assertEqual(self.state()["history"], [])
            self.db.rollback()

    def test_changed_goal_or_principle_before_confirmation_requires_a_new_draft(self):
        for kind in ("goal", "principle"):
            with self.subTest(kind=kind):
                self.principle()
                draft = self.prepared(principles=[("cash", 1)])
                if kind == "goal":
                    policy.save_goal(self.db, "pf", "security-A", "value", 2, recorded_at=T2)
                else:
                    self.principle(2, recorded_at=T2, interpretation="留足现金")
                with self.assertRaisesRegex(ValueError, "stale"):
                    self.decision(draft, at=T3)
                self.assertEqual(self.state()["status"], "draft")
            self.db.rollback()

    def test_withdrawal_still_requires_exact_owner_and_digest_after_goal_revision(self):
        self.portfolio()
        self.goal()
        self.goal(path="short_term", valid_until=T3)
        draft = self.draft(goals=[("security-A", path, 1) for path in ("value", "short_term")])
        self.decision(draft)
        policy.save_goal(self.db, "pf", "security-A", "short_term", 2, recorded_at=T3)
        for changes in (dict(actor="owner-B"), dict(draft_sha256="0" * 64)):
            with self.subTest(changes=changes), self.assertRaises(PermissionError):
                self.decision(draft, ref="wrong", action="withdraw", at=T4, **changes)
        self.decision(draft, ref="owner", action="withdraw", at=T5)
        self.assertEqual(self.state(T4)["configuration"]["sha256"], draft["sha256"])
        self.assertIsNone(self.state(T5)["configuration"])
        self.assertEqual(len(self.state()["history"]), 3)


class PolicyAuthorityTests(unittest.TestCase):
    def setUp(self):
        self.f = InvestmentPolicyTests()
        self.f.setUp()
        self.addCleanup(self.f.doCleanups)
        self.db = self.f.db
        self.draft = self.f.prepared()
        self.ref = "instruction"
        self.claim = dict(actor="owner-A", portfolio_id="pf", draft_revision=1,
                          draft_sha256=self.draft["sha256"], action="confirm", issued_at=T2,
                          effective_at=T2, source_sha256=hashlib.sha256(b"confirmed").hexdigest())

    def grant(self, now=T2, **params):
        return _grant(self.db, self.draft, self.ref, self.claim, now, **params)

    def confirm(self, at=T2, **changes):
        return policy.import_decision(self.db, self.ref, recorded_at=at,
                                      verifier={self.ref: self.claim | changes}.get)

    def supersede(self, disposition="revoke", at=T4):
        return _grant(self.db, self.draft, "revision", self.claim, at, revision=2,
                      decision_id="fixture-instruction", issued_at=at, valid_from=at,
                      source_sha256="c"*64, disposition=disposition)

    def reject(self, **changes):
        self.grant(**changes)
        with self.assertRaises(PermissionError):
            self.confirm()
        self.assertIsNone(self.f.state()["effective"])

    def test_missing_decision(self):
        with self.assertRaises(PermissionError):
            self.confirm()

    def test_other_actor(self):
        self.reject(actor="owner-B")

    def test_wrong_native_message(self):
        self.reject(source_sha256="e"*64)

    def test_research_only(self):
        self.reject(scope="research.read")

    def test_other_account(self):
        self.reject(subject="acct-B")

    def test_other_portfolio(self):
        self.reject(object_id="q")

    def test_other_draft(self):
        self.reject(object_version="1"*64)

    def test_wrong_currency(self):
        self.reject(currency="EUR")

    def test_paid_amount(self):
        self.reject(max_minor=1)

    def test_issuance_mismatch(self):
        self.reject(issued_at=T1)

    def test_future_grant(self):
        self.reject(valid_from=T4)

    def test_already_denied(self):
        self.reject(disposition="deny")

    def test_control_known_later(self):
        self.grant(now=T3)
        with self.assertRaises(PermissionError):
            self.confirm()
        self.confirm(at=T3)
        self.assertIsNone(self.f.state(T2)["effective"])
        self.assertTrue(self.f.state(T3)["configuration"])

    def test_expiry_exact_boundary(self):
        self.grant(expires_at=T4)
        self.confirm()
        self.assertTrue(self.f.state(T3)["effective"])
        self.assertIsNone(self.f.state("2024-01-02T14:40:00Z")["configuration"])

    def test_current_grant_required_when_registering_late(self):
        self.grant(expires_at=T3)
        with self.assertRaises(PermissionError):
            self.confirm(at=T4)

    def test_control_withdrawal_only(self):
        self.grant()
        self.confirm()
        self.supersede()
        self.assertEqual(self.f.state(T3)["effective"]["revision"], 1)
        self.assertIsNone(self.f.state(T4)["effective"])
        self.assertIsNone(self.f.state(T5)["configuration"])

    def test_old_approval_after_reissue(self):
        self.grant()
        self.confirm()
        self.supersede("grant")
        self.assertIsNone(self.f.state()["effective"])

    def test_no_stale_cached_policy(self):
        self.grant()
        self.confirm()
        self.supersede("deny")
        ref = dict(version=self.draft["sha256"], source="policy/pf")
        self.assertIsNotNone(policy.checked_reference(self.db, ref, as_of=T3, read_at=T5))
        self.assertIsNone(policy.checked_reference(self.db, ref, as_of=T3, read_at=T5, require_current=True))

    def test_same_time_revocation_and_confirmation(self):
        self.grant()
        self.confirm()
        self.supersede(at=T2)
        self.assertIsNone(self.f.state(T2)["effective"])

    def test_withdrawal_requires_its_own_scope(self):
        self.grant()
        self.confirm()
        self.ref = "withdrawal"
        self.claim.update(action="withdraw", issued_at=T3, effective_at=T3, source_sha256="b"*64)
        self.grant(now=T3, scope="policy.confirm")
        with self.assertRaises(PermissionError):
            self.confirm(at=T3)
        self.assertTrue(self.f.state()["configuration"])

    def test_no_old_policies_on_loss_of_proof(self):
        self.grant()
        self.confirm()
        self.db.execute("DELETE FROM control_authority_event")
        self.assertIsNone(self.f.state()["configuration"])

    def test_moved_native_expiry(self):
        self.grant(expires_at=T3)
        self.confirm()
        self.db.execute("UPDATE control_authority_event SET body=replace(body,'14:30:00','15:30:00')")
        self.assertIsNone(self.f.state()["configuration"])

    def test_sources_lost_by_trigger_roll_back(self):
        self.grant()
        self.db.execute("""CREATE TEMP TRIGGER lose_approval AFTER INSERT ON inv_policy_record
            WHEN new.decision_ref IS NOT NULL BEGIN DELETE FROM control_authority_event; END""")
        with self.assertRaises(PermissionError):
            self.confirm()
        self.assertEqual(len(self.f.state()["history"]), 1)
        self.assertEqual(self.db.execute("SELECT count(*) FROM control_authority_event").fetchone()[0], 1)

    def test_withdrawal_never_revives_superseded_draft(self):
        self.grant()
        self.confirm()
        revised = self.f.draft(3, recorded_at=T3)
        self.f.decision(revised, ref="second", at=T3)
        self.db.execute("DELETE FROM control_authority_event WHERE event_id='second'")
        self.assertIsNone(self.f.state()["configuration"])


    def test_exact_retry_after_control_revocation(self):
        self.grant()
        self.confirm()
        self.supersede()
        with self.assertRaises(PermissionError):
            self.confirm(at=T4)
        self.assertEqual(len(self.f.state()["history"]), 2)

    def test_retry_wrong_action_after_replacement(self):
        self.grant()
        self.confirm()
        self.supersede("grant")
        with self.assertRaises(PermissionError):
            self.confirm(at=T5)

    def test_old_read_before_confirmation_clock(self):
        self.grant()
        self.confirm()
        self.db.execute("UPDATE control_authority_event SET recorded_at=?",
                        ("2024-01-02T14:50:00.000000+00:00",))
        self.assertIsNone(self.f.state(T4)["configuration"])

    def test_independent_verifier_cannot_switch_to_shadow_ledger(self):
        self.grant()
        self.db.execute("CREATE TEMP TABLE control_authority_event AS SELECT * FROM main.control_authority_event")
        with self.assertRaisesRegex(ValueError, "shadowed"):
            self.confirm()

    def test_no_alternate_authority_on_register_loss(self):
        self.grant()
        self.confirm()
        self.db.execute("DROP TABLE control_authority_event")
        with self.assertRaisesRegex(ValueError, "control register"):
            self.f.state()

    def test_replay_cannot_carry_another_receipt_identity(self):
        self.grant()
        self.confirm()
        self.db.execute("UPDATE control_authority_event SET event_id='other'")
        self.assertIsNone(self.f.state()["effective"])

    def test_old_policy_cannot_become_current_on_renewal(self):
        self.grant()
        self.confirm()
        self.supersede()
        _grant(self.db, self.draft, "third", self.claim, T5, revision=3,
               decision_id="fixture-instruction", issued_at=T5, valid_from=T5)
        self.assertTrue(self.f.state(T3)["configuration"])
        self.assertIsNone(self.f.state(T4)["configuration"])
        self.assertIsNone(self.f.state(T5)["configuration"])


class PrincipleEvidenceTests(unittest.TestCase):
    def setUp(self):
        self.f = InvestmentPolicyTests()
        self.f.setUp()
        self.addCleanup(self.f.doCleanups)
        self.db = self.f.db
        self.source = "user-record:12"

    def save(self, evidence, **changes):
        fields = dict(original="保留应急资金。", sources=[self.source], scenario="账户规划",
                      interpretation="单列现金需求", recorded_at=T1)
        return policy.save_principle(self.db, "cash", 1, verifier=evidence.get, **(fields | changes))

    def reject(self, record, **changes):
        entry = self.save({self.source: record}, **changes)
        self.assertEqual(entry["status"], "pending_explanation")
        draft = self.f.prepared(principles=[("cash", 1)])
        self.assertIn("principle:cash", draft["missing"])
        with self.assertRaisesRegex(ValueError, "missing configuration"):
            self.f.decision(draft)

    def test_unverified_source(self):
        item = policy.save_principle(self.db, "cash", 1, original="原文", interpretation="解释",
                                     scenario="账户规划", sources=["not-an-origin"], recorded_at=T0)
        self.assertEqual(item["status"], "pending_explanation")

    def test_unknown_reference(self):
        self.reject(None)

    def test_sent_without_receipt(self):
        self.reject(_source(self.db, delivered=False))

    def test_late_receiver(self):
        self.reject(_source(self.db, received=T2))

    def test_inverted_receipt_time(self):
        self.reject(_source(self.db, sent=T1, received=T0))

    def test_wrong_receiver(self):
        self.reject(_source(self.db, packet_changes={"receiver": "02"}))

    def test_document_revised_after_send(self):
        self.reject(_source(self.db) | {"version": "other"})

    def test_old_text(self):
        self.reject(_source(self.db), original="改过的原文")

    def test_lost_alias(self):
        self.reject(_source(self.db, ref="user-record:13"))

    def test_duplicate_source(self):
        self.reject(_source(self.db), sources=[self.source, self.source])

    def test_conflicting_scenario(self):
        self.reject(_source(self.db), scenario="实盘交易")

    def test_receipt_swap(self):
        self.reject(_source(self.db) | {"receipt_id": "another-receipt"})

    def test_other_purpose(self):
        self.reject(_source(self.db, principle_id="other"))

    def test_different_owner(self):
        self.save({self.source: _source(self.db, owner="other")})
        self.assertIn("principle:cash", self.f.prepared(principles=[("cash", 1)])["missing"])

    def test_receipt_removed_after_confirmation(self):
        self.save({self.source: _source(self.db)})
        self.f.decision(self.f.prepared(principles=[("cash", 1)]))
        self.assertTrue(self.f.state()["configuration"])
        self.db.execute("DELETE FROM control_contracts WHERE kind='receive'")
        self.assertIsNone(self.f.state()["configuration"])

    def test_receipt_removed_before_adoption(self):
        self.save({self.source: _source(self.db)})
        draft = self.f.prepared(principles=[("cash", 1)])
        self.db.execute("DELETE FROM control_contracts WHERE kind='send'")
        with self.assertRaisesRegex(ValueError, "principle"):
            self.f.decision(draft)

    def test_real_receipt_matches_record_and_revision(self):
        doc = _source(self.db)
        first = self.save({self.source: doc})
        self.assertEqual(first["status"], "interpreted")
        self.assertEqual(first["proofs"][0]["receipt_id"], "in/user-record:12")
        self.assertEqual(self.f.principle(2, recorded_at=T2, interpretation="优先预留")["status"], "interpreted")
        self.assertEqual(set(policy.principle_diff(self.db, "cash", 1, 2)), {"interpretation"})
        self.assertEqual(policy.principle_at(self.db, "cash", T1), first)

    def test_changed_interpretation_does_not_inherit_authorization(self):
        self.save({self.source: _source(self.db)})
        self.f.decision(self.f.prepared(principles=[("cash", 1)]))
        row = self.db.execute("SELECT body FROM inv_policy_record WHERE kind='principle'").fetchone()
        edited = row[0].replace("单列现金需求", "新增规则")
        self.db.execute("UPDATE inv_policy_record SET body=?,digest=? WHERE kind='principle'",
                        (edited, hashlib.sha256(edited.encode()).hexdigest()))
        self.assertIsNone(self.f.state()["configuration"])

    def test_control_reject_not_superseded_by_different_receipt(self):
        doc = _source(self.db, delivered=False)
        history = contracts.handle(_row_cursor(self.db), "history", {"transfer_id": doc["transfer_id"]}, now=T1)
        packet = history["sent"]["packet"]
        delivery = dict(transfer_id=doc["transfer_id"], receipt_id=doc["receipt_id"], receiver="01")
        contracts.handle(_row_cursor(self.db), "receive", dict(delivery, packet=packet | {"digest": ""}), now=T1)
        contracts.handle(_row_cursor(self.db), "receive", dict(delivery, packet=packet, receipt_id="other"), now=T1)
        self.reject(doc)

    def test_evidence_rewritten_on_registration(self):
        self.db.execute("""CREATE TEMP TRIGGER discard_proof AFTER INSERT ON inv_policy_record
             WHEN new.kind='principle' BEGIN DELETE FROM control_contracts WHERE kind='receive'; END""")
        with self.assertRaisesRegex(ValueError, "principle"):
            self.save({self.source: _source(self.db)})
        self.assertIsNone(policy.principle_at(self.db, "cash", T1))

    def test_extraneous_claim(self):
        self.reject(_source(self.db) | {"approved": True})

    def test_snapshot_from_a_later_run(self):
        self.reject(_source(self.db, packet_changes={"as_of": T3}))

    def test_unresolved_owner(self):
        self.reject(_source(self.db, owner="  "))

    def test_source_receipts_must_be_rechecked_before_retry(self):
        self.save({self.source: _source(self.db)})
        draft = self.f.prepared(principles=[("cash", 1)])
        self.f.decision(draft)
        self.db.execute("DELETE FROM control_contracts WHERE kind='send'")
        with self.assertRaises(PermissionError):
            policy.import_decision(self.db, "fixed-confirm-1", recorded_at=T3, verifier=self.f.receipts.get)


class ImportedGoalTests(unittest.TestCase):
    """The test host owns both the source and the 05 -> 01 receipts."""

    def setUp(self):
        self.f = InvestmentPolicyTests()
        self.f.setUp()
        self.addCleanup(self.f.doCleanups)
        self.db = self.f.db
        self.portfolio = self.f.portfolio()
        self.fields = dict(lookback="12 months", valid_until=LONG, review_at=LONG,
                           review_condition="review cash", liquidity_needed_at=LONG,
                           fund_use="long term", budget="3000.10", currency="USD",
                           risk_preference="preserve liquidity", payoff_horizon="6 months",
                           review_interval="monthly")

    def deliver(self, *, receive=True, sent=T0, received=T1, rule="investment.goal.v1", **changes):
        doc = dict(source_ref="goal-ref", version="frozen-1", available_at=T0, owner="owner-A",
                   portfolio_id="pf", portfolio_sha256=self.portfolio["sha256"], mode="actual_planning",
                   security_id="security-A", path="value", revision=1, fields=self.fields.copy()) | changes
        route = dict(transfer_id="transfer/" + doc["source_ref"], receipt_id="receipt/" + doc["source_ref"])
        data = dict(snapshot_id="goal/" + doc["source_ref"], rule_version=rule,
                    available_at=doc["available_at"], records_digest=contracts.digest(doc))
        packet = dict(schema_version=contracts.VERSION, object_type="DataSnapshot", sender="05",
                      receiver="01", as_of=T0, source_ref=doc["source_ref"], run_id="research-fixture",
                      transfer_id=route["transfer_id"], data=data)
        message = contracts.handle(_row_cursor(self.db), "send", packet, now=sent)
        if receive:
            contracts.handle(_row_cursor(self.db), "receive",
                             dict(route, receiver="01", packet=message["packet"]), now=received)
        return doc | route

    def load(self, doc, at=T1, revision=1, ref="goal-ref"):
        return policy.import_goal(self.db, "pf", "security-A", "value", revision, source_ref=ref,
                                  recorded_at=at, verifier={ref: doc}.get)

    def denied(self, doc, **kwargs):
        with self.assertRaises((ValueError, PermissionError)):
            self.load(doc, **kwargs)
        self.assertEqual(policy.goals_at(self.db, "pf", "security-A", T5), [])

    def members(self, path="value", at=T5, **changes):
        params = dict(owner="owner-A", account_alias="acct-A", capacity_ref="cap-A",
                      mode="actual_planning", as_of=at, security_id="security-A", path=path)
        return policy.account_members(self.db, **(params | changes))

    def test_verified_delivery_to_current_account_and_policy(self):
        doc = self.deliver()
        goal = self.load(doc)
        self.assertEqual(goal["origin"], "snapshot")
        self.assertEqual(goal, self.load(doc))
        self.assertEqual(self.members(at=T0), [])
        [member] = self.members()
        self.assertEqual(member["goal"]["sha256"], goal["sha256"])
        self.assertEqual((member["key"], member["goal"]["budget"]), ("pf", "3000.10"))
        draft = self.f.draft()
        self.f.decision(draft)
        self.assertEqual(self.f.state()["configuration"]["goals"][0][3], goal["sha256"])

    def test_local_goal_does_not_claim_a_delivery(self):
        self.assertEqual(self.f.goal()["origin"], "manual")
        self.assertEqual(self.members()[0]["goal"]["origin"], "manual")
        self.assertEqual(self.db.execute("SELECT count(*) FROM control_contracts").fetchone()[0], 0)
        with self.assertRaises(TypeError):
            self.f.goal(source_ref="claim", origin="snapshot")

    def test_account_views_bind_exact_security_path_and_mode(self):
        self.f.portfolio("trial", mode="trial")
        self.f.portfolio("other", owner="owner-B")
        self.f.portfolio("unbound", account_alias=None, capacity_ref=None)
        self.f.goal("other", budget="222")
        self.f.goal("trial", budget="99")
        self.f.goal("unbound", budget="99")
        self.f.goal(path="short_term", valid_until=T4, budget="120")
        self.load(self.deliver())
        self.assertEqual([(x["key"], x["goal"]["budget"]) for x in self.members()], [("pf", "3000.10")])
        self.assertEqual(self.members(mode="trial")[0]["goal"]["budget"], "99")
        self.assertEqual(self.members(path="short_term")[0]["goal"]["review_due"], ["valid_until"])
        for change in (dict(capacity_ref="wrong"), dict(security_id="other"), dict(account_alias="other")):
            self.assertEqual(self.members(**change), [])
        with self.assertRaises(ValueError):
            self.members(path=None)

    def test_amount_revision_changes_goal_not_owner_or_prior_receipt(self):
        first = self.load(self.deliver())
        before = self.members()
        draft = self.f.draft()
        self.f.decision(draft)
        next_doc = self.deliver(source_ref="second", version="frozen-2", revision=2,
                                fields=self.fields | {"budget": "40"}, received=T3)
        second = self.load(next_doc, T3, 2, "second")
        self.assertEqual(self.members(at=T2), before)
        self.assertEqual(self.members()[0]["sha256"], before[0]["sha256"])
        self.assertNotEqual(first["sha256"], second["sha256"])
        self.assertEqual(self.members()[0]["goal"]["budget"], "40")
        self.assertEqual(self.f.state()["configuration"]["goals"][0][3], first["sha256"])

    def test_send_alone_is_not_an_import(self):
        self.denied(self.deliver(receive=False))

    def test_prior_to_receipt(self):
        self.denied(self.deliver(received=T2))

    def test_received_before_sent(self):
        self.denied(self.deliver(sent=T2), at=T3)

    def test_unsupported_schema(self):
        self.denied(self.deliver(rule="investment.goal.v0"))

    def test_not_resolved(self):
        self.denied(None)

    def test_wrong_ref(self):
        self.denied(self.deliver(), ref="unrelated")

    def test_changed_original_after_delivery(self):
        doc = self.deliver()
        for key in self.fields:
            with self.subTest(field=key):
                self.denied(doc | {"fields": self.fields | {key: None}})
        for key in ("version", "transfer_id", "receipt_id"):
            with self.subTest(field=key):
                self.denied(doc | {key: "other"})

    def test_strict_document_schema_and_identity(self):
        for idx, change in enumerate((dict(owner="owner-B"), dict(portfolio_id="other"), dict(mode="trial"),
                                      dict(path="short_term"), dict(security_id="other"), dict(revision=True),
                                      dict(revision=2), dict(portfolio_sha256="0"*64), dict(version=" "),
                                      dict(fields={}), dict(override=True), dict(fields=self.fields | {"extra": "x"}))):
            with self.subTest(case=idx):
                ref = "invalid-" + str(idx)
                self.denied(self.deliver(source_ref=ref, **change), ref=ref)

    def test_missing_answer_is_not_an_inferred_preference(self):
        self.load(self.deliver(fields=self.fields | {"risk_preference": None}))
        self.assertIn("risk_preference", self.members()[0]["goal"]["missing"])
        with self.assertRaisesRegex(ValueError, "risk_preference"):
            self.f.decision(self.f.draft())

    def test_receipt_removed_invalidates_confirmation_and_read(self):
        doc = self.deliver()
        self.load(doc)
        draft = self.f.draft()
        self.f.decision(draft)
        self.db.execute("DELETE FROM control_contracts WHERE kind='receive'")
        self.assertEqual(self.f.state()["status"], "unverified")
        self.assertIsNone(self.f.state()["configuration"])
        for call in (lambda: self.load(doc), self.members, lambda: self.f.draft(3, recorded_at=T4),
                     lambda: policy.import_decision(self.db, "fixed-confirm-1", recorded_at=T4,
                                                    verifier=self.f.receipts.get)):
            with self.assertRaises((PermissionError, ValueError)):
                call()

    def test_proof_lost_before_policy_decision(self):
        self.load(self.deliver())
        draft = self.f.draft()
        self.db.execute("DELETE FROM control_contracts WHERE kind='send'")
        with self.assertRaises((PermissionError, ValueError)):
            self.f.decision(draft)
        self.assertIsNone(self.f.state()["effective"])

    def test_receipt_loss_on_insert_rolls_back(self):
        doc = self.deliver()
        self.db.execute("""CREATE TEMP TRIGGER lose_goal_receipt AFTER INSERT ON inv_policy_record
                            WHEN NEW.kind='goal' BEGIN DELETE FROM control_contracts WHERE kind='receive'; END""")
        self.denied(doc)
        self.assertEqual(self.db.execute("SELECT count(*) FROM control_contracts").fetchone()[0], 2)
        self.assertTrue(self.db.in_transaction)

    def test_conflicting_source_does_not_replace_current(self):
        before = self.load(self.deliver())
        other = self.deliver(source_ref="alternative", fields=self.fields | {"budget": "100"})
        with self.assertRaisesRegex(ValueError, "conflicting"):
            self.load(other, ref="alternative")
        self.assertEqual(self.members()[0]["goal"]["sha256"], before["sha256"])

    def test_reject_registry_shadow(self):
        doc = self.deliver()
        self.db.execute("CREATE TEMP TABLE control_contracts AS SELECT * FROM main.control_contracts")
        self.denied(doc)

    def test_portfolio_must_exist_when_external_terms_are_known(self):
        self.denied(self.deliver(available_at="2024-01-02T08:59:59-05:00"))

    def test_missing_answer_cannot_be_suppressed_by_reindexing(self):
        self.load(self.deliver(fields=self.fields | {"risk_preference": None}))
        row = self.db.execute("SELECT body FROM inv_policy_record WHERE kind='goal'").fetchone()
        forged = dict(json.loads(row[0]), missing=[], user_decisions=[])
        body = json.dumps(forged, ensure_ascii=False, sort_keys=True, separators=(",", ":"))
        self.db.execute("UPDATE inv_policy_record SET body=?,digest=? WHERE kind='goal'",
                        (body, hashlib.sha256(body.encode()).hexdigest()))
        with self.assertRaises(PermissionError):
            self.f.draft()

    def test_separate_portfolio_can_still_confirm_its_own_goal(self):
        other = self.f.portfolio("other", strategy_id="different")
        doc = self.deliver(portfolio_id="other", portfolio_sha256=other["sha256"])
        policy.import_goal(self.db, "other", "security-A", "value", 1, source_ref="goal-ref",
                           recorded_at=T1, verifier={"goal-ref":doc}.get)
        self.db.execute("DELETE FROM control_contracts WHERE kind='receive'")
        self.f.goal()
        draft = self.f.draft()
        self.f.decision(draft)
        self.assertEqual(self.f.state()["configuration"]["portfolio_id"], "pf")
        with self.assertRaises(PermissionError):
            self.members()

    def test_prior_untagged_record_does_not_count_as_manual(self):
        goal = self.f.goal()
        for key in ("origin", "portfolio_sha256", "sha256"):
            goal.pop(key)
        body = json.dumps(goal, ensure_ascii=False, sort_keys=True, separators=(",", ":"))
        self.db.execute("UPDATE inv_policy_record SET body=?,digest=? WHERE kind='goal'",
                        (body, hashlib.sha256(body.encode()).hexdigest()))
        with self.assertRaises(PermissionError):
            self.members()

    def test_out_of_order_version_is_not_first(self):
        with self.assertRaisesRegex(ValueError, "missing predecessor"):
            self.load(self.deliver(revision=2), revision=2)
        self.assertEqual(self.members(), [])

    def test_wrong_receipt_for_another_accepted_document(self):
        item = self.deliver()
        another = self.deliver(source_ref="another")
        self.denied(item | {"receipt_id": another["receipt_id"]})
