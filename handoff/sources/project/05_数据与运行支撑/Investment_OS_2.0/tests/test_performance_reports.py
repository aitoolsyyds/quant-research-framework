"""Read-only fixed evaluation windows. All pins, cut revisions and clocks are local values."""
import unittest
from copy import deepcopy

from domains.control.contracts import digest
from domains.performance.attribution import (
    factor_attribution, implementation_shortfall, security_contributions, strategy_contributions,
)
from domains.performance.reports import (
    build_report, compare_strategy, feedback_for, read_report, review_hypothesis, review_sensitivity,
)
from test_performance_attribution import A, account, at, model, orders, packet, run, seal, stocks, virtual


POOL = "eligible_universe_equal_weight"


def reference(book, kind):
    period = dict(start_at=at(9), end_at=at(12), available_at=at(12), cost_fraction="0.01")
    if kind == "market":
        period["gross_return"] = "0.05"
    else:
        period.update(eligibility=dict(snapshot_id="pool-1", eligibility_ref="pool", members=[A],
                                       as_of=at(8), available_at=at(8), complete=True),
                      member_returns={A: dict(gross_return="-0.04", delisted=True, exit_ref="exit")})
    basis = {k: book[k] for k in ("scope", "currency", "benchmark_ref", "valuation_basis",
                                  "dividend_basis", "return_basis", "cost_policy")}
    return dict(basis, kind=kind, source_ref=kind, source_version="v1", permitted=True, license_ref="L",
                benchmark_id="NASDAQ_COMPOSITE_TR" if kind == "market" else "eligible", periods=[period])


def comparison(book, path="value"):
    frozen = dict(path=path, strategy_ids=book["strategy_ids"], config_id="cfg", frozen_at=at(7),
                  start_at=at(9), end_at=at(12), source_ref="F", source_version="1", conditions=["close"],
                  cost_policy="cost", benchmark_ref="bench", eligibility_ref="pool")
    chain, parent = {}, None
    for kind, hour in (("score", 8), ("target", 9), ("risk", 10), ("execution", 12)):
        key = "stage-" + kind
        chain[kind] = dict(stage=kind, record_id=key, parent_id=parent, source_ref=key,
                           status="sealed", source_version="v1", available_at=at(hour),
                           run_id=book["run_id"], ledger_id=book["ledger_id"],
                           event_upper_seq=book["event_upper_seq"], account_digest=book["digest"])
        parent = key
    combined = path == "combined"
    chain["execution"]["fill_ids"] = [] if combined else ["f"]
    order_packet = packet(book, orders=[], orders_complete=True) if combined else orders(book)
    return packet(book, frozen=frozen, chain=chain, benchmarks={k: reference(book, k) for k in ("market", POOL)},
                  contributions=run(security_contributions, book, stocks(book)),
                  shortfall=run(implementation_shortfall, book, order_packet),
                  strategies=run(strategy_contributions, book, virtual(book)) if combined else None)


def hypothesis(book):
    return packet(book, decision=dict(record_id="d1", source_ref="decision", action="override",
                                      rationale="manual review", decision_at=at(9),
                                      strategy_id="long", instrument_id=A),
                  hypothesis=dict(hypothesis_id="h1", source_ref="card", source_version="v1",
                                  instrument_id=A, recorded_at=at(7), available_at=at(8),
                                  observe_until=at(12), event="contract_signed", expected=True),
                  fact=dict(source_ref="filing", instrument_id=A, observed_at=at(12), available_at=at(13),
                            event="contract_signed", occurred=False),
                  price_outcome=dict(instrument_id=A, source_ref="prices", start_at=at(9), end_at=at(12),
                                     available_at=at(12), price_return="0.10"),
                  questions=["Why did the price rise?"])


def sensitivity(book):
    cases = [dict(trial_id="lower_fee", start_at=at(9), end_at=at(12), extra_fee_cents=-50,
                  delay_seconds=0),
             dict(trial_id="delay", start_at=at(9), end_at=at(12), extra_fee_cents=20, delay_seconds=60)]
    attempts = [dict(row, participants=["long"], tuned=False, measured_at=at(13), failure=None,
                     source_ref="trial-" + row["trial_id"], delay_ref="quote",
                     delay_cost_cents=30 if row["delay_seconds"] else 0) for row in cases]
    plan = dict(experiment_id="exp1", source_ref="plan", source_version="1", participants=["long"],
                frozen_at=at(7), start_at=at(9), end_at=at(12), trials=cases)
    return packet(book, plan=plan, attempts=attempts, log_complete=True, untouched=True, access_ref="history",
                  comparison=run(compare_strategy, book, comparison(book)), consumptions=[])


def report_packet(book):
    convention = dict(frequency="irregular", calendar_ref="cal", source_ref="methods", source_version="1",
                      periods_per_year=252, min_periods=2, boundaries=[at(9), at(12)])
    rates = dict(currency="USD", source_ref="rate", source_version="v1",
                 periods=[dict(start_at=at(9), end_at=at(12), available_at=at(12), risk_free_return="0")])
    policy = dict(account_id="acct", mode="trial", currency="USD", config_id="cfg", status="effective",
                  confirmation_ref="confirmation", source_ref="policy", available_at=at(8),
                  effective_at=at(8), expires_at=at(17), account_limits=dict(max_drawdown_bps=500))
    config = dict(source_ref="config", source_version="1", config_id="cfg", available_at=at(8))
    execution = dict(config, source_ref="rules", matching_rule="observed fills", price_basis="raw",
                     cost_policy="cost")
    return packet(book, comparison=run(compare_strategy, book, comparison(book)),
                  metric_inputs=dict(convention=convention, rates=rates, policy=policy),
                  config=config, execution_assumptions=execution, code_ref="src:1",
                  steps=["verify inputs", "reconcile", "review"], issues=["one period"],
                  last_verified_at=at(13), refresh_failure=None,
                  review=run(review_hypothesis, book, hypothesis(book)), feedback_available_at=at(15))


def feedback(history, hour):
    return feedback_for(history, trusted=dict(history=digest(history)), decision_at=at(hour),
                        consumer_run_id="other", record_id="decision:2", purpose="tuning")


def read(history, key, hour=18):
    return read_report(history, key, trusted=dict(history=digest(history)), as_of=at(hour))


def correction(book, previous):
    corrected = deepcopy(book)
    corrected["event_upper_seq"] = corrected["points"][-1]["event_upper_seq"] = 3
    corrected["points"][-1]["snapshot_digest"] = digest("corrected")
    corrected["manifest_digest"] = digest("manifest:2")
    corrected = seal(corrected)
    data = report_packet(corrected)
    data.update(supersedes=previous["report_id"], correction_reason="late correction",
                source_version="2", last_verified_at=at(16), feedback_available_at=at(17),
                published_at=at(16), available_at=at(16), read_at=at(16))
    pins = dict(series=digest(corrected), packet=digest(data), previous=digest(previous))
    return build_report(corrected, data, trusted=pins, as_of=at(16), previous=previous)


class Reports(unittest.TestCase):
    def setUp(self):
        self.book = account(True)

    def test_S07_14_ok(self):
        for path in ("value", "short_term", "combined"):
            b = account(path != "combined")
            r = run(compare_strategy, b, comparison(b, path))
            self.assertEqual((r["path"], r["status"]), (path, "ok"))
            self.assertEqual(r["frozen"]["conditions"], ["close"])
            self.assertEqual(r["attribution"]["contributions"]["net_pnl_cents"], r["net_pnl_cents"])
            self.assertEqual(r["failures"], [])
        self.assertEqual(r["attribution"]["strategies"]["net_pnl_cents"], 300)

    def test_S07_14_error(self):
        p = comparison(self.book)
        del p["chain"]["target"]
        p["chain"]["risk"].update(status="failed", failure="missing approval")
        del p["benchmarks"]["market"]
        r = run(compare_strategy, self.book, p)
        self.assertEqual(r["coverage"], "local_only")
        self.assertEqual(r["failures"][0]["reason"], "missing approval")
        self.assertIn("missing:target", r["gaps"])
        self.assertIsNone(r["benchmarks"]["market"]["cumulative_excess"])

    def test_combined_performance_keeps_factor_residual_and_shared_costs(self):
        b = account()
        p = comparison(b, "combined")
        p["factors"] = run(factor_attribution, b, model(b))
        result = run(compare_strategy, b, p)
        self.assertEqual(result["attribution"]["factors"]["residual_return"], "0.004")
        self.assertEqual(result["attribution"]["strategies"]["shared_cost_cents"], 100)
        self.assertEqual(result["net_pnl_cents"], 300)

    def test_S07_14_acceptance(self):
        p = comparison(self.book)
        r = run(compare_strategy, self.book, p)
        self.assertEqual(r["net_return"], "-0.005")  # (8900 + 10*1100 - 20000)/20000
        self.assertEqual((r["fees_cents"], r["gross_return"]), (100, "0"))
        self.assertEqual(r["benchmarks"]["market"]["cumulative_excess"], "-0.045")
        self.assertEqual(r["benchmarks"][POOL]["cumulative_excess"], "0.045")
        for stage in ("execution", "target"):
            q = deepcopy(p)
            del q["chain"][stage]["source_version"]
            self.assertEqual(run(compare_strategy, self.book, q)["coverage"], "local_only")

    def test_mixed_scope_duplicate_or_future_version(self):
        for kind, changes in (("target", dict(record_id="stage-score")),
                              ("execution", dict(event_upper_seq=1)), ("score", dict(available_at=at(11))),
                              ("target", dict(ledger_id="other")), ("execution", dict(fill_ids=[])),
                              ("risk", dict(parent_id="bad")), ("risk", dict(mode="actual_planning"))):
            p = comparison(self.book)
            p["chain"][kind].update(changes)
            with self.subTest(kind=kind, changes=changes), self.assertRaises(ValueError):
                run(compare_strategy, self.book, p)
        p = comparison(self.book)
        p["contributions"]["net_pnl_cents"] = 0
        with self.assertRaisesRegex(ValueError, "CONTENT_REVISED"):
            run(compare_strategy, self.book, p)

    def test_benchmark_exit_missing_cannot_be_ignored(self):
        p = comparison(self.book)
        p["benchmarks"][POOL]["periods"][0]["member_returns"][A]["exit_ref"] = None
        r = run(compare_strategy, self.book, p)
        self.assertEqual(r["status"], "partial")
        self.assertEqual(r["benchmarks"][POOL]["missing_members"], [A])

    def test_reject_benchmark_from_a_different_cut(self):
        for change in (dict(event_upper_seq=1), dict(account_digest="other")):
            p = comparison(self.book)
            p["benchmarks"]["market"].update(change)
            with self.assertRaisesRegex(ValueError, "BENCHMARK"):
                run(compare_strategy, self.book, p)

    def test_S07_15_ok(self):
        p = hypothesis(self.book)
        p["decision"]["action"] = "no_trade"
        p["fact"]["occurred"] = True
        r = run(review_hypothesis, self.book, p)
        self.assertEqual(r["finding"], "supported")
        self.assertEqual(r["decision"]["action"], "no_trade")
        self.assertEqual(len(r["questions"]), 1)
        p["fact"] = None
        self.assertEqual(run(review_hypothesis, self.book, p)["finding"], "insufficient_evidence")

    def test_S07_15_error(self):
        p = hypothesis(self.book)
        p["hypothesis"]["available_at"] = at(10)
        self.assertTrue(run(review_hypothesis, self.book, p)["retrospective"])
        p["hypothesis"] = None
        r = run(review_hypothesis, self.book, p)
        self.assertEqual(r["finding"], "insufficient_evidence")
        self.assertIn("retrospective", r["gaps"])

    def test_S07_15_acceptance(self):
        r = run(build_report, self.book, report_packet(self.book))
        self.assertEqual(r["review"]["price_outcome"]["price_return"], "0.10")
        self.assertEqual(r["review"]["finding"], "unsupported")
        self.assertEqual(feedback([r], 14), dict(status="not_yet_available", decision_at=at(14)))
        receipt = feedback([r], 15)
        self.assertEqual((receipt["source_run_id"], receipt["record_id"]), ("R1", "decision:2"))
        self.assertEqual(receipt["event_upper_seq"], 2)
        p = sensitivity(self.book)
        p.update(consumptions=[receipt], published_at=at(16), available_at=at(16), read_at=at(16))
        result = run(review_sensitivity, self.book, p, 16)
        self.assertFalse(result["independent"])
        self.assertIn("feedback_used_for_tuning", result["gaps"])

    def test_review_rejects_wrong_period_and_future_fact(self):
        for change in (dict(instrument_id="perm-2"), dict(available_at=at(14)),
                       dict(observed_at=at(11)), dict(occurred=1)):
            p = hypothesis(self.book)
            p["fact"].update(change)
            with self.assertRaises(ValueError):
                run(review_hypothesis, self.book, p)

    def test_feedback_receipt_must_match_its_source_and_time(self):
        report = run(build_report, self.book, report_packet(self.book))
        receipt = feedback([report], 15)
        p = sensitivity(self.book)
        p.update(published_at=at(16), available_at=at(16), read_at=at(16))
        for change in (dict(event_upper_seq=3), dict(source_run_id="another"),
                       dict(decision_at=at(14)), dict(start_at=at(10))):
            p["consumptions"] = [seal(dict(receipt, **change))]
            with self.subTest(change=change), self.assertRaises(ValueError):
                run(review_sensitivity, self.book, p, 16)
        p["consumptions"] = [receipt, receipt]
        with self.assertRaisesRegex(ValueError, "DUPLICATE"):
            run(review_sensitivity, self.book, p, 16)

    def test_S07_16_ok(self):
        r = run(review_sensitivity, self.book, sensitivity(self.book))
        self.assertEqual(r["observed_range_cents"], [-150, -50])
        self.assertEqual(r["attempt_count"], 2)
        self.assertTrue(r["sign_stable"] and r["independent"])
        self.assertEqual(r["uncertainty"], "observed_scenarios_only")

    def test_S07_16_error(self):
        p = sensitivity(self.book)
        p["plan"]["frozen_at"] = at(12)
        p["log_complete"] = False
        p["attempts"][0]["tuned"] = True
        result = run(review_sensitivity, self.book, p)
        self.assertEqual(result["sample_role"], "exploratory")
        self.assertIn("post_hoc_split", result["gaps"])
        self.assertIn("unverified_access", result["gaps"])
        self.assertIsNone(result["sign_stable"])

    def test_S07_16_acceptance(self):
        p = sensitivity(self.book)
        p["attempts"][0].update(failure="missing quote", delay_cost_cents=None)
        p["attempts"].append(dict(p["attempts"][1], trial_id="new", extra_fee_cents=50))
        r = run(review_sensitivity, self.book, p)
        self.assertFalse(r["independent"])
        self.assertEqual(r["attempts"]["new"]["adjusted_cents"], -180)
        self.assertEqual(r["attempts"]["delay"]["delta_cents"], -50)
        self.assertIn("unplanned_or_changed:new", r["gaps"])
        self.assertEqual(r["attempts"]["lower_fee"]["failure"], "missing quote")
        self.assertIsNone(r["attempts"]["lower_fee"]["adjusted_cents"])

    def test_uncertain_trial_log_and_missing_delay_quote(self):
        p = sensitivity(self.book)
        p.pop("untouched")
        self.assertFalse(run(review_sensitivity, self.book, p)["independent"])
        p["attempts"].pop(0)
        self.assertIn("missing_attempt:lower_fee", run(review_sensitivity, self.book, p)["gaps"])
        p["attempts"].append(p["attempts"][0])
        with self.assertRaisesRegex(ValueError, "DUPLICATE"):
            run(review_sensitivity, self.book, p)
        p["attempts"].pop()
        del p["attempts"][0]["delay_ref"]
        with self.assertRaises(ValueError):
            run(review_sensitivity, self.book, p)

    def test_S07_17_ok(self):
        p = report_packet(self.book)
        r = run(build_report, self.book, p)
        self.assertTrue(r["reproducible"])
        self.assertEqual(r["curve"][0]["wealth"], "0.995")
        self.assertEqual(r["differences"][POOL], "0.045")
        self.assertEqual(r["steps"], p["steps"])
        self.assertIn("one period", r["gaps"])
        self.assertIsNone(r["metrics"]["sharpe"])
        self.assertEqual(r, run(build_report, self.book, p))

    def test_S07_17_error(self):
        p = report_packet(self.book)
        del p["execution_assumptions"], p["code_ref"]
        p["metric_inputs"]["rates"] = None
        r = run(build_report, self.book, p)
        self.assertFalse(r["reproducible"])
        self.assertEqual(set(r["missing"]), {"execution_assumptions", "code_ref", "rates"})
        p["config"]["config_id"] = "invalid"
        with self.assertRaisesRegex(ValueError, "CONFIG_CONFLICT"):
            run(build_report, self.book, p)

    def test_S07_17_acceptance(self):
        old = run(build_report, self.book, report_packet(self.book))
        new = correction(self.book, old)
        history = [old, new]
        before = read(history, old["report_id"], 15)
        self.assertFalse(before["stale"])
        after = read(history, old["report_id"])
        self.assertTrue(after["stale"])
        self.assertEqual(after["superseded_by"], new["report_id"])
        self.assertEqual(after["report"]["event_upper_seq"], 2)
        self.assertEqual(after["report"]["valuation"]["points"][-1]["snapshot_digest"], old["snapshot_digest"])
        self.assertEqual(after["report"]["config"]["config_id"], "cfg")
        self.assertEqual(after["report"]["execution_assumptions"]["matching_rule"], "observed fills")
        self.assertEqual(read(history, new["report_id"])["report"]["event_upper_seq"], 3)
        p = report_packet(self.book)
        p.update(refresh_failure="timeout", last_verified_at=at(12))
        failed = run(build_report, self.book, p)
        self.assertTrue(failed["stale"])
        self.assertEqual(failed["last_verified_at"], at(12))
        self.assertFalse(failed["reproducible"])
        self.assertNotIn("review", feedback([failed], 15))

    def test_readback_detachment_and_stale_feedback(self):
        old = run(build_report, self.book, report_packet(self.book))
        new = correction(self.book, old)
        history = [old, new]
        with self.assertRaisesRegex(ValueError, "FEEDBACK_NOT_VISIBLE"):
            read(history, old["report_id"], 14)
        with self.assertRaisesRegex(ValueError, "DUPLICATE_OR_REVERSED_HISTORY"):
            feedback([old, new, old], 15)
        self.assertEqual(feedback(history, 15)["report_id"], old["report_id"])
        self.assertEqual(feedback(history, 16)["status"], "not_yet_available")
        self.assertEqual(feedback(history, 17)["report_id"], new["report_id"])
        read(history, old["report_id"])["report"]["config"].clear()
        self.assertEqual(old["config"]["config_id"], "cfg")
        for bad in ([new], [old, old], [new, old]):
            with self.assertRaises(ValueError):
                read(bad, old["report_id"])
        old["valuation"]["points"][0]["nav_cents"] += 1
        with self.assertRaisesRegex(ValueError, "CONTENT_REVISED"):
            read(history, old["report_id"])

    def test_report_cannot_mix_reconciled_revisions(self):
        p = report_packet(self.book)
        revised = deepcopy(self.book)
        revised["points"][-1]["snapshot_digest"] = digest("other history")
        revised = seal(revised)
        p["review"] = run(review_hypothesis, revised, hypothesis(revised))
        with self.assertRaisesRegex(ValueError, "LEDGER_CUT_CONFLICT"):
            run(build_report, self.book, p)
        p = report_packet(self.book)
        p["feedback_available_at"] = at(12)
        with self.assertRaisesRegex(ValueError, "FEEDBACK_BEFORE_REPORT"):
            run(build_report, self.book, p)

    def test_missing_rate_coverage_and_unrelated_experiment(self):
        p = report_packet(self.book)
        p["metric_inputs"]["rates"]["periods"].clear()
        result = run(build_report, self.book, p)
        self.assertFalse(result["reproducible"])
        self.assertIn("rate_coverage", result["missing"])
        p["sensitivity"] = run(review_sensitivity, self.book, sensitivity(self.book))
        p["comparison"] = run(compare_strategy, self.book, comparison(self.book, "short_term"))
        with self.assertRaisesRegex(ValueError, "EXPERIMENT_COMPARISON_CONFLICT"):
            run(build_report, self.book, p)
