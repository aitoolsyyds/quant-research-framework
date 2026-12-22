"""Fixed registry and resolver fixtures. No runner, file database or market data."""
from copy import deepcopy
import sqlite3
import unittest

from domains.investment import adoption


T0 = "2025-02-01T00:00:00+00:00"
T1 = "2025-02-02T00:00:00+00:00"
T2 = "2025-02-03T00:00:00+00:00"
T3 = "2025-02-04T00:00:00+00:00"
T4 = "2025-02-05T00:00:00+00:00"
T5 = "2025-02-06T00:00:00+00:00"


class AdoptionTests(unittest.TestCase):
    def setUp(self):
        self.db = sqlite3.connect(":memory:")
        self.addCleanup(self.db.close)
        self.db.execute("BEGIN")
        adoption.install(self.db)
        self.sources = {}
        self.denied = set()
        self.calls = []
        self.basis = dict(start="2021-01-01T00:00:00+00:00", end="2024-01-01T00:00:00+00:00",
                          benchmark_ref="usd-total-return+equal-weight/v2", universe_ref="nasdaq-pit/v2",
                          currency="USD", risk_ref="limits/1", data_ref="prices/1",
                          method_ref="execution-clock/1", cost_bps={"fees": "0.25", "spread": "1.50"})
        self.scope = dict(market="nasdaq_common_stock", horizon="1m", data_ref="prices/1",
                          objective="after-cost-selection", factor_version="factor/v2", rule_version="rule/v3")
        self.add("policy", "policy/v1", T0, status="effective",
                 rule=dict(self.scope, cost_model_ref="cost/v1"))
        self.add("factor_plan", "plan/1", T0, **self.scope, baseline_ref="no-factor/1", criteria_ref="criteria/1")
        self.add("factor_report", "report/1", T2, **self.scope, run_ref="research/1", calculation="pass")
        self.add("factor_validation", "validation/1", T3, **self.scope, report_ref="report/1",
                 plan_ref="plan/1", baseline_ref="no-factor/1", criteria_ref="criteria/1",
                 run_ref="independent/2", cost_model_ref="cost/v1", holdout="independent_untouched",
                 started_at=T2, attempts={"trial/1": "failed", "trial/2": "completed"},
                 evaluated_attempt_ref="trial/2", manifest_complete=True,
                 calculation="pass", selection="pass", after_cost="pass", incremental="pass")
        self.rules = dict(value="value/1", short_term="short/2", combined="both/1")

    def add(self, kind, ref, at, **fields):
        self.sources[kind, ref] = dict(source_ref=ref, available_at=at, **deepcopy(fields))

    def resolve(self, kind, ref, *, as_of, read_at):
        self.calls.append((kind, ref, as_of, read_at))
        if (kind, ref) in self.denied:
            raise PermissionError("access revoked")
        return deepcopy(self.sources.get((kind, ref)))

    def clocks(self, at, read=None):
        return dict(as_of=at, read_at=read or at, resolve=self.resolve)

    def freeze(self, **overrides):
        args = dict(policy_ref="policy/v1", rules=self.rules, basis=self.basis, **self.clocks(T0))
        return adoption.freeze_comparison(self.db, "comparison/1", **(args | overrides))

    def attempt(self, ref, arm, *, result_fields=None, **overrides):
        fields = dict(comparison_id="comparison/1", basis=self.basis, arm=arm, rule_version=self.rules[arm],
                      started_at=T1, outcome="completed", result_ref="result/" + ref, limitations=[])
        fields.update(overrides)
        if fields["result_ref"]:
            self.add("comparison_result", fields["result_ref"], T2, attempt_ref=ref,
                     comparison_id=fields["comparison_id"], basis=fields["basis"], **(result_fields or {}))
        self.add("comparison_attempt", ref, T2, **fields)
        return adoption.record_attempt(self.db, "comparison/1", ref, **self.clocks(T3))

    def history(self, at=T4, read=None):
        return adoption.comparison_history(self.db, "comparison/1", **self.clocks(at, read))

    def pair(self, left, right):
        return adoption.pair_attempts(self.db, "comparison/1", left, right, **self.clocks(T4))

    def assess(self, key="assessment/1", **overrides):
        args = dict(policy_ref="policy/v1", report_ref="report/1", validation_ref="validation/1",
                    **self.clocks(T3, T4))
        return adoption.assess_factor(self.db, key, **(args | overrides))

    def test_S01_12_ok(self):
        self.freeze()
        self.attempt("a", "value", limitations=["small sample"])
        self.attempt("b", "combined", outcome="failed", result_ref=None, limitations=["missing benchmark"])
        history = self.history()
        self.assertEqual(history["configuration"]["rules"], self.rules)
        self.assertEqual(history["configuration"]["basis"]["cost_bps"], {"fees": "0.25", "spread": "1.50"})
        self.assertEqual([(x["attempt_ref"], x["result_ref"], x["limitations"]) for x in history["attempts"]],
                         [("a", "result/a", ["small sample"]), ("b", None, ["missing benchmark"])])
        self.assertIsNone(self.pair("a", "b")["pair"])

    def test_S01_12_error(self):
        self.freeze()
        self.attempt("a", "value")
        self.attempt("b", "short_term", rule_version="short/1",
                     basis=dict(self.basis, benchmark_ref="other", risk_ref="other", currency="EUR"))
        result = self.pair("a", "b")
        self.assertEqual(result["status"], "not_comparable")
        self.assertIsNone(result["pair"])
        self.assertEqual({x["reason"] for x in result["gaps"]}, {"benchmark_ref", "risk_ref", "currency", "rule_version"})

    def test_S01_12_acceptance(self):
        self.freeze()
        self.attempt("first", "value")
        self.attempt("omission", "short_term", basis=dict(self.basis, cost_bps={"fees": "0.25"}))
        rejected = self.pair("first", "omission")
        self.assertEqual(rejected["gaps"], [{"attempt_ref": "omission", "reason": "cost_bps.spread"}])
        self.assertIsNone(rejected["pair"])
        self.attempt("corrected", "short_term", basis=dict(self.basis, cost_bps={"fees": "0.250", "spread": "1.5"}))
        paired = self.pair("first", "corrected")
        self.assertEqual([(x["attempt_ref"], x["result_ref"]) for x in paired["pair"]],
                         [("first", "result/first"), ("corrected", "result/corrected")])
        self.assertEqual(len(self.history()["attempts"]), 3)
        self.assertEqual(self.pair("first", "omission"), rejected)

    def test_S01_13_ok(self):
        positive = self.assess()
        self.assertEqual((positive["status"], positive["policy_suggestion"], positive["policy_effect"]),
                         ("supported", "submit_policy_change_for_user_review", "none"))
        self.assertEqual(positive["attempts"], {"trial/1": "failed", "trial/2": "completed"})
        current = self.sources["factor_validation", "validation/1"]
        self.add("factor_validation", "negative", T3, **{k: v for k, v in current.items()
                                                         if k not in ("source_ref", "available_at", "after_cost")},
                 after_cost="fail")
        negative = self.assess("negative/read", validation_ref="negative")
        missing = self.assess("missing/read", validation_ref=None)
        self.assertEqual((negative["status"], negative["policy_effect"]), ("not_supported", "none"))
        self.assertEqual((missing["status"], missing["policy_effect"]), ("insufficient_evidence", "none"))
        self.assertEqual(adoption.assessment_at(self.db, "negative/read", **self.clocks(T4)), negative)

    def test_S01_13_error(self):
        evidence = self.sources["factor_validation", "validation/1"]
        for field in ("selection", "after_cost", "incremental"):
            del evidence[field]
        decision = self.assess()
        self.assertEqual(decision["status"], "insufficient_evidence")
        self.assertEqual(set(decision["gaps"]), {"selection", "after_cost", "incremental"})

    def test_S01_13_acceptance(self):
        for kind, ref in (("factor_report", "report/1"), ("factor_validation", "validation/1"),
                          ("factor_plan", "plan/1")):
            self.sources[kind, ref]["market"] = "other_market"
        decision = self.assess()
        self.assertEqual(decision["status"], "insufficient_evidence")
        self.assertIn("market", decision["gaps"])

    def test_no_posthoc_or_contaminated_support(self):
        evidence = self.sources["factor_validation", "validation/1"]
        for field, value, reason in [
            ("holdout", "used_for_tuning", "holdout"), ("started_at", T0, "validation_timing"),
            ("manifest_complete", False, "attempt_manifest"), ("criteria_ref", "other", "predeclared_criteria_or_baseline"),
            ("cost_model_ref", "fees_only", "cost_model"), ("run_ref", "research/1", "independent_run"),
            ("horizon", "1d", "horizon"), ("data_ref", "other", "data_ref"), ("objective", "other", "objective"),
            ("evaluated_attempt_ref", "trial/1", "attempt_manifest"), ("report_ref", "other", "validation_binding"),
        ]:
            with self.subTest(field=field):
                old, evidence[field] = evidence[field], value
                result = self.assess(field)
                self.assertEqual(result["status"], "insufficient_evidence")
                self.assertIn(reason, result["gaps"])
                evidence[field] = old

    def test_result_must_bind_to_trial_and_actual_costs(self):
        self.freeze()
        self.attempt("original", "value")
        trial = self.sources["comparison_attempt", "original"]
        for ref, result in [
            ("missing", None),
            ("misbound", dict(attempt_ref="other", comparison_id="comparison/1", basis=self.basis)),
            ("cheap", dict(attempt_ref="cheap", comparison_id="comparison/1",
                           basis=dict(self.basis, cost_bps={"fees": "0.25"}))),
        ]:
            with self.subTest(ref=ref):
                replica = dict(trial, source_ref=ref, result_ref="result/" + ref,
                               arm="short_term", rule_version="short/2")
                self.sources["comparison_attempt", ref] = replica
                if result:
                    self.add("comparison_result", replica["result_ref"], T2, **result)
                adoption.record_attempt(self.db, "comparison/1", ref, **self.clocks(T3))
                pair = self.pair("original", ref)
                reason = {"missing": "missing_result", "misbound": "result_binding", "cheap": "cost_bps.spread"}[ref]
                self.assertIn({"attempt_ref": ref, "reason": reason}, pair["gaps"])
                self.assertIsNone(pair["pair"])

    def test_incremental_value_and_cost_must_be_demonstrated(self):
        validation = self.sources["factor_validation", "validation/1"]
        validation.update(incremental="fail", after_cost="pass")
        self.assertEqual(self.assess("adding-no-value")["status"], "not_supported")
        validation.update(incremental="pass", after_cost="unknown")
        self.assertEqual(self.assess("gross-only")["status"], "insufficient_evidence")

    def test_cutoff_offset_late_read_and_revocation(self):
        self.assess()
        self.assertIsNone(adoption.assessment_at(self.db, "assessment/1", **self.clocks(T3, T5)))
        found = adoption.assessment_at(self.db, "assessment/1", **self.clocks("2025-02-05T08:00:00+08:00", T5))
        self.assertEqual(found["status"], "supported")
        self.assertTrue(self.calls[-1][2].startswith("2025-02-04"))
        self.assertTrue(self.calls[-1][3].startswith("2025-02-06"))
        self.denied.add(("factor_report", "report/1"))
        with self.assertRaises(PermissionError):
            adoption.assessment_at(self.db, "assessment/1", **self.clocks(T4, T5))
        with self.assertRaises(PermissionError):
            self.assess("forged")
        with self.assertRaises(ValueError):
            self.assess(as_of=T5)
        with self.assertRaises(ValueError):
            self.assess(as_of="2025-02-04T00:00:00")

    def test_future_validation_and_self_report(self):
        self.sources["factor_validation", "validation/1"]["available_at"] = T4
        self.sources["factor_report", "report/1"].update(approved=True, independent=True, adoption="approved")
        result = self.assess()
        self.assertEqual(result["status"], "insufficient_evidence")
        self.assertIn("missing_independent_validation", result["gaps"])
        self.assertIsNone(result["attempts"])

    def test_unavailable_or_forged_policy(self):
        self.sources["policy", "policy/v1"].update(status="draft", approved=True)
        with self.assertRaises(ValueError):
            self.freeze()
        self.assertEqual(self.assess()["status"], "insufficient_evidence")
        self.sources["policy", "policy/v1"]["source_ref"] = "different/version"
        with self.assertRaises(ValueError):
            self.assess("bad-binding")

    def test_all_comparison_dimensions_and_identical_omission(self):
        self.freeze()
        for field in self.basis:
            with self.subTest(field=field):
                partial = dict(self.basis)
                del partial[field]
                trial = self.attempt("missing-" + field, "combined", basis=partial)
                self.assertFalse(trial["comparable"])
        self.attempt("left", "value", basis=dict(self.basis, cost_bps={}))
        self.attempt("right", "short_term", basis=dict(self.basis, cost_bps={}))
        self.assertIsNone(self.pair("left", "right")["pair"])

    def test_clock_equality_and_visibility_of_attempts(self):
        self.freeze()
        early = self.attempt("premature", "value", started_at="2025-01-31T23:59:59+00:00")
        self.assertIn("trial_timing", early["gaps"])
        equal = self.attempt("on-time", "short_term", started_at="2025-02-01T08:00:00+08:00")
        self.assertTrue(equal["comparable"])
        self.assertEqual(self.history(T2, T4)["attempts"], [])
        self.assertEqual(len(self.history(T3, T4)["attempts"]), 2)
        self.assertIsNone(self.pair("on-time", "on-time")["pair"])
        self.denied.add(("comparison_attempt", "on-time"))
        with self.assertRaises(PermissionError):
            self.pair("premature", "on-time")

    def test_immutable_retry_and_caller_rollback(self):
        self.freeze()
        self.attempt("one", "value")
        self.attempt("one", "value")
        with self.assertRaises(ValueError):
            self.attempt("one", "value", rule_version="changed")
        with self.assertRaises(ValueError):
            self.freeze(rules=dict(self.rules, value="value/2"))
        self.assertEqual(len(self.history()["attempts"]), 1)
        self.assertEqual(self.assess(), self.assess())
        self.db.rollback()
        self.assertEqual(self.db.execute("SELECT name FROM sqlite_master").fetchall(), [])

    def test_no_implicit_transaction_or_float_cost(self):
        self.db.commit()
        with self.assertRaises(ValueError):
            self.freeze()
        self.db.execute("BEGIN")
        for invalid in (0.25, "NaN", "-1", "1e-2", True):
            with self.subTest(invalid=invalid), self.assertRaises(ValueError):
                self.freeze(basis=dict(self.basis, cost_bps={"fees": invalid}))

    def test_result_cannot_contradict_the_frozen_candidate_or_attempt(self):
        self.freeze()
        self.attempt("original", "value")
        for field, value in (("rule_version", "short/old"), ("arm", "combined"),
                             ("policy_ref", "policy/v2"), ("outcome", "failed")):
            with self.subTest(field=field):
                trial = self.attempt(field, "short_term", result_fields={field: value})
                self.assertIn("result_binding", trial["gaps"])
                self.assertIsNone(self.pair("original", field)["pair"])
        self.assertEqual(len(self.history()["attempts"]), 5)

    def test_identical_early_results_do_not_finish_the_comparison_window(self):
        self.basis["end"] = T3
        self.freeze()
        self.attempt("a", "value")
        self.attempt("b", "short_term")
        result = self.pair("a", "b")
        self.assertEqual(result["status"], "not_comparable")
        self.assertIsNone(result["pair"])
        self.assertEqual([gap["reason"] for gap in result["gaps"]], ["incomplete_window"] * 2)

    def test_attempt_cannot_override_frozen_policy(self):
        self.freeze()
        self.attempt("a", "value")
        trial = self.attempt("b", "combined", policy_ref="policy/v2")
        self.assertIn("policy_ref", trial["gaps"])
        self.assertIsNone(self.pair("a", "b")["pair"])

    def test_conflicting_cost_model_cannot_support_adoption(self):
        for kind, ref in (("factor_plan", "plan/1"), ("factor_report", "report/1")):
            with self.subTest(kind=kind):
                self.sources[kind, ref]["cost_model_ref"] = "fees-only"
                decision = self.assess(kind)
                self.assertEqual(decision["status"], "insufficient_evidence")
                self.assertIn("cost_model", decision["gaps"])
                self.assertEqual(decision["policy_effect"], "none")
            del self.sources[kind, ref]["cost_model_ref"]

    def test_validation_cannot_start_against_a_report_that_is_not_yet_available(self):
        self.sources["factor_validation", "validation/1"]["started_at"] = T1
        result = self.assess()
        self.assertEqual(result["status"], "insufficient_evidence")
        self.assertIn("report_postdates_validation", result["gaps"])

    def test_policy_status_must_agree_with_its_effective_window(self):
        policy = self.sources["policy", "policy/v1"]
        for key, value in (("first_visible_at", T4), ("effective_at", T4),
                           ("withdrawn_at", T3), ("expires_at", T3)):
            policy[key] = value
            with self.subTest(key=key, action="assess"):
                result = self.assess(key)
                self.assertEqual(result["status"], "insufficient_evidence")
                self.assertIn("missing_effective_policy", result["gaps"])
            with self.subTest(key=key, action="freeze"), self.assertRaisesRegex(ValueError, "effective policy"):
                self.freeze(as_of=T3, read_at=T3)
            del policy[key]

    def test_consistent_policy_and_result_at_inclusive_start_and_window_end(self):
        self.sources["policy", "policy/v1"].update(first_visible_at=T0, effective_at=T0, expires_at=T4)
        self.basis["end"] = T2
        self.freeze()
        self.attempt("a", "value")
        self.attempt("b", "short_term", result_fields=dict(arm="short_term", rule_version="short/2",
                                                         policy_ref="policy/v1", outcome="completed"))
        self.assertEqual(self.pair("a", "b")["status"], "comparable")
        self.assertEqual(self.assess()["status"], "supported")
