"""S08 hand-labelled fixtures. Synthetic pins here stand in for separate host reads."""
import unittest
from copy import deepcopy

from domains.control.contracts import digest
from domains.performance import experiments as exp


def at(d):
    return f"2026-01-{d:02d}T10:00:00-05:00"


def ctx(d):
    return dict(schema_version="1.0.0", run_id=f"audit-{d}", source_ref=f"fixture-{d}",
                account_id="acct", strategy_id="long", config_id="config-1", mode="trial",
                currency="USD", as_of=at(d))


def clocks(d):
    return dict(published_at=at(d), available_at=at(d), received_at=at(d))


def pins(**rows):
    return {k: digest(v) for k, v in rows.items()}


def entry():
    return dict(entry_id="e1", method_id="article", kind="paper", origin_ref="paper:v1",
                version="v1", purpose="compare", problem="ranking", replaces=None,
                change_reason=None, **clocks(1))


def change():
    return dict(current_version="v0", difference="reverse sign", roots=["direction"],
                interfaces=["scores"], license_ref="lic", fee_cents=0, permission_ref="read")


def impact():
    graph = dict(direction=["selection"], selection=["report", "history"], history=[], report=[])
    return exp.assess_impact(ctx(2), exp.candidate_catalog(ctx(1), [entry()]), "e1", change(), graph)


def plan():
    basis = dict(task_id="classify", start="2021-01-01T00:00:00Z", end="2024-01-01T00:00:00Z",
                 data_refs=["sample-1"], config_id="config-1", prompt_version="p1", tool_version="t1",
                 resource_ref="cpu-1", scoring_ref="exact-1", cost_model_ref="cost-v1",
                 universe_ref="members-v1", benchmark_ref="paired-v1")
    return dict(experiment_id="ex", hypothesis="fewer errors", basis=basis,
                baseline=dict(version="v0", producer="old", code_version="c0", model_version="m0"),
                candidate=dict(version="v1", producer="new", code_version="c1", model_version="m1"),
                criteria=dict(min_correct=2, min_selection_bps=3, min_net_bps=1,
                              max_risk_bps=10, max_fee_cents=30),
                holdout=dict(sample_id="final", start=basis["end"], end="2026-01-01T00:00:00Z",
                             reserved_at="2023-12-01T00:00:00Z", reservation_ref="split-1"))


def cases():
    def row(key, expected, category, review):
        return dict(case_id=key, expected=expected, category=category, review=review,
                    error_type=None if category == "normal" else "missing_field",
                    reviewer="referee", source_ref="sample:" + key, license_ref="allowed",
                    **clocks(2))
    return [row("ok", 9, "normal", "verified"), row("bad", "deny", "error", "verified"),
            row("unclear", None, "error", "disputed")]


def freeze():
    return exp.freeze_benchmark(ctx(3), exp.candidate_catalog(ctx(1), [entry()]), "e1", plan(), cases())


def run(bench, arm):
    old = arm == "baseline"
    return dict(run_id=arm, source_ref="ref:" + arm, benchmark_digest=bench["sha256"],
                method=deepcopy(bench["plan"][arm]), basis=deepcopy(bench["plan"]["basis"]),
                started_at=at(4), failure=None, **clocks(5),
                outcomes=[dict(case_id="ok", observed=9, reason="3 times 3"),
                          dict(case_id="bad", observed="accept" if old else "deny",
                               reason="default" if old else "missing field"),
                          dict(case_id="unclear", observed="abstain", reason="unknown")])


def pair():
    bench = freeze()
    return exp.score_baseline(ctx(5), bench, run(bench, "baseline")), run(bench, "candidate")


def comparison():
    return exp.compare_methods(ctx(6), *pair())


def evidence(comp):
    return dict(comparison_digest=comp["sha256"], sample_id="final", started_at=at(7),
                run_id="independent", source_ref="holdout:1", reviewer="auditor",
                evidence_type="fixture", failure=None, pilot_status="unused",
                log_complete=True, access_log_ref="access-1", pilot_review_ref="pilot-review",
                prior_uses=[], calculation=True, selection_bps=4, net_bps=2, risk_bps=10,
                fee_cents=30, counterevidence=["bad-period-1"], **clocks(8))


def challenge(**changes):
    comp = comparison()
    proof = dict(evidence(comp), **changes)
    return exp.assess_challenger(ctx(8), comp, proof, trusted=pins(comparison=comp, validation=proof))


class ExperimentTests(unittest.TestCase):
    def test_S08_01_ok(self):
        catalog = exp.candidate_catalog(ctx(1), [entry()])
        self.assertEqual(catalog["entries"]["e1"]["purpose"], "compare")
        self.assertEqual(catalog["pending"], {})

    def test_S08_01_error(self):
        row = entry()
        del row["origin_ref"], row["version"]
        catalog = exp.candidate_catalog(ctx(2), [row])
        self.assertEqual(catalog["pending"]["e1"], ["origin_ref", "version"])
        with self.assertRaisesRegex(ValueError, "UNVERIFIED"):
            exp.freeze_benchmark(ctx(3), catalog, "e1", plan(), cases())

    def test_S08_01_acceptance(self):
        new = dict(entry(), entry_id="e2", replaces="e1", version="v2", origin_ref="paper:v2",
                   change_reason="erratum", **clocks(2))
        catalog = exp.candidate_catalog(ctx(2), [entry(), new])
        self.assertEqual(catalog["entries"]["e2"]["replaces"], "e1")
        self.assertEqual(catalog["entries"]["e1"]["origin_ref"], "paper:v1")
        with self.assertRaisesRegex(ValueError, "SUPERSEDED"):
            exp.assess_impact(ctx(3), catalog, "e1", change(), {})

    def test_catalog_duplicate_fork_and_identity_conflict(self):
        for other in (entry(), dict(entry(), entry_id="new"),
                      dict(entry(), entry_id="new", replaces="e1", change_reason="edited")):
            with self.subTest(other=other), self.assertRaises(ValueError):
                exp.candidate_catalog(ctx(2), [entry(), other])

    def test_source_cutoff_and_invalid_timezones(self):
        for stamp in ("2026-01-01T15:00:00.000001Z", "2026-01-01T15:00:00",
                      "2026-01-01T15:00:00-00:00", "2026-01-01T14:59:59Z"):
            with self.subTest(stamp=stamp), self.assertRaises(ValueError):
                exp.candidate_catalog(ctx(1), [dict(entry(), received_at=stamp)])
        self.assertEqual(exp.candidate_catalog(ctx(1), [dict(entry(), received_at="2026-01-01T15:00:00Z")])
                         ["status"], "documented")

    def test_S08_02_ok(self):
        out = impact()
        self.assertEqual(out["pending"], [])
        self.assertEqual(out["revalidate"], ["direction", "history", "report", "selection"])

    def test_S08_02_error(self):
        cat = exp.candidate_catalog(ctx(1), [entry()])
        out = exp.assess_impact(ctx(2), cat, "e1", dict(change(), fee_cents=None),
                                {"direction": ["selection"], "selection": ["direction", "unknown"]})
        self.assertEqual(out["status"], "partial")
        self.assertEqual(out["unknown"], ["unknown"])
        self.assertEqual(out["pending"], ["fee_cents"])

    def test_S08_02_acceptance(self):
        out = impact()
        self.assertEqual(out["affected"]["direction"], ["selection"])
        self.assertEqual(out["affected"]["selection"], ["report", "history"])

    def test_frozen_impact_rejects_mixed_identity_and_boolean_cost(self):
        cat = exp.candidate_catalog(ctx(1), [entry()])
        for field in ("account_id", "config_id", "strategy_id", "mode", "currency", "schema_version"):
            with self.subTest(field=field), self.assertRaises(ValueError):
                exp.assess_impact(dict(ctx(2), **{field: "other"}), cat, "e1", change(), {})
        with self.assertRaises(ValueError):
            exp.assess_impact(ctx(2), cat, "e1", dict(change(), fee_cents=False), {})

    def test_S08_03_ok(self):
        base, _ = pair()
        self.assertEqual(base["benchmark"]["scoring"], "exact_match")
        self.assertEqual(base["score"]["accuracy"], 0.5)
        self.assertEqual(base["score"]["errors"], ["bad"])

    def test_S08_03_error(self):
        self.assertEqual(freeze()["disputed"], ["unclear"])
        for key, value in (("reviewer", "new"), ("license_ref", None), ("expected", True),
                           ("received_at", at(4)), ("case_id", "bad")):
            rows = cases()
            rows[0][key] = value
            with self.subTest(key=key), self.assertRaises(ValueError):
                exp.freeze_benchmark(ctx(3), exp.candidate_catalog(ctx(1), [entry()]), "e1", plan(), rows)

    def test_S08_03_acceptance(self):
        comp = comparison()
        self.assertEqual(comp["baseline"]["correct"], 1)
        self.assertEqual(comp["candidate"]["correct"], 2)
        self.assertEqual(comp["candidate"]["known_count"], 2)
        self.assertEqual(comp["candidate"]["accuracy"], 1)

    def test_no_posthoc_freeze_or_missing_known_controls(self):
        bench = freeze()
        receipt = run(bench, "baseline")
        with self.assertRaisesRegex(ValueError, "TIMING"):
            exp.score_baseline(ctx(5), bench, dict(receipt, started_at=at(3)))
        with self.assertRaisesRegex(ValueError, "INADEQUATE"):
            exp.freeze_benchmark(ctx(3), exp.candidate_catalog(ctx(1), [entry()]), "e1", plan(), cases()[:1])

    def test_S08_04_ok(self):
        comp = comparison()
        self.assertEqual(comp["status"], "comparable")
        self.assertEqual(comp["correct_delta"], 1)
        self.assertFalse(comp["gaps"])

    def test_S08_04_error(self):
        for field in ("resource_ref", "task_id", "tool_version", "prompt_version", "config_id"):
            left, right = pair()
            right["basis"][field] = "other"
            out = exp.compare_methods(ctx(6), left, right)
            self.assertEqual(out["gaps"]["candidate"], [field])
            self.assertIsNone(out["correct_delta"])

    def test_S08_04_acceptance(self):
        left, right = pair()
        diff = exp.compare_methods(ctx(6), left, right)["differences"]["bad"]
        self.assertEqual(diff["candidate"]["reason"], "missing field")
        self.assertEqual(diff["baseline"]["reason"], "default")
        right["basis"]["data_refs"].append("extra")
        out = exp.compare_methods(ctx(6), left, right)
        self.assertEqual(out["status"], "not_comparable")
        self.assertEqual(out["gaps"]["candidate"], ["data_refs"])
        self.assertIsNone(out["candidate"]["accuracy"])

    def test_same_window_across_offsets_preserves_original_time_zone(self):
        left, right = pair()
        start = "2020-12-31T19:00:00-05:00"
        right["basis"]["start"] = start
        comp = exp.compare_methods(ctx(6), left, right)
        self.assertEqual(comp["status"], "comparable")
        self.assertEqual(comp["candidate"]["run"]["basis"]["start"], start)

    def test_failed_baseline_and_missing_case_prevent_comparison(self):
        bench = freeze()
        old = dict(run(bench, "baseline"), outcomes=[], failure="timeout")
        left = exp.score_baseline(ctx(5), bench, old)
        right = run(bench, "candidate")
        right["outcomes"].pop()
        out = exp.compare_methods(ctx(6), left, right)
        self.assertEqual(out["baseline"]["run"]["failure"], "timeout")
        self.assertIn("failed_run", out["gaps"]["baseline"])
        self.assertIn("missing_cases", out["gaps"]["candidate"])
        self.assertIsNone(out["correct_delta"])

    def test_run_replay_mixed_snapshot_and_tamper(self):
        left, right = pair()
        for changed in (dict(right, run_id="baseline"), dict(right, source_ref="ref:baseline"),
                        dict(right, benchmark_digest="revised"),
                        dict(right, outcomes=right["outcomes"] * 2)):
            with self.assertRaises(ValueError):
                exp.compare_methods(ctx(6), left, changed)
        left["score"]["correct"] = 2
        with self.assertRaisesRegex(ValueError, "REVISED"):
            exp.compare_methods(ctx(6), left, right)

    def test_S08_05_ok(self):
        result = challenge()
        self.assertEqual(result["status"], "retain_for_review")
        self.assertEqual(result["effect"], "none")
        self.assertEqual(result["data"]["result_digest"], digest(result["result"]))
        self.assertEqual(result["result"]["validation"]["counterevidence"], ["bad-period-1"])

    def test_S08_05_error(self):
        use = dict(trial_id="x", sample_id="renamed", start="2024-04-01T12:00:00Z",
                   label_end="2024-05-01T12:00:00Z", purpose="tuning", source_ref="used",
                   failure="aborted", at=at(8))
        out = challenge(prior_uses=[use])
        self.assertEqual(out["status"], "continue_testing")
        self.assertIn("prior_use:x", out["result"]["gaps"])
        self.assertEqual(out["result"]["checks"], {})
        with self.assertRaisesRegex(ValueError, "DUPLICATE"):
            challenge(prior_uses=[use, use])

    def test_S08_05_acceptance(self):
        result = challenge(selection_bps=0)
        self.assertTrue(result["result"]["checks"]["calculation"])
        self.assertEqual(result["result"]["failed"], ["selection"])
        self.assertEqual(result["status"], "reject")
        self.assertEqual(result["effect"], "none")

    def test_holdout_history_unknown_or_cross_boundary_is_exploratory(self):
        use = dict(trial_id="edge", sample_id="earlier", start="2023-12-30T00:00:00Z",
                   label_end="2024-01-01T00:00:00Z", purpose="development", source_ref="overlap",
                   failure=None, at=at(2))
        for patch in (dict(log_complete=False), dict(access_log_ref=None),
                      dict(pilot_review_ref=None), dict(pilot_status="used"),
                      dict(pilot_status="unknown"), dict(prior_uses=[use])):
            with self.subTest(patch=patch):
                self.assertEqual(challenge(**patch)["status"], "continue_testing")

    def test_holdout_failure_preserved_and_conflicting_values_rejected(self):
        out = challenge(failure="interrupted", calculation=None, selection_bps=None,
                        net_bps=None, fee_cents=None, risk_bps=None)
        self.assertEqual(out["result"]["gaps"], ["failed_validation"])
        self.assertEqual(out["result"]["validation"]["failure"], "interrupted")
        self.assertEqual(out["status"], "continue_testing")
        with self.assertRaisesRegex(ValueError, "FAILED_VALIDATION"):
            challenge(failure="interrupted")

    def test_retrospective_split_is_not_independent(self):
        design = plan()
        design["holdout"]["reserved_at"] = design["holdout"]["start"]
        bench = exp.freeze_benchmark(ctx(3), exp.candidate_catalog(ctx(1), [entry()]), "e1", design, cases())
        left = exp.score_baseline(ctx(5), bench, run(bench, "baseline"))
        comp = exp.compare_methods(ctx(6), left, run(bench, "candidate"))
        proof = evidence(comp)
        out = exp.assess_challenger(ctx(8), comp, proof, trusted=pins(comparison=comp, validation=proof))
        self.assertEqual(out["result"]["gaps"], ["post_hoc_split"])
        self.assertEqual(out["status"], "continue_testing")

    def test_risk_increment_cost_and_calculation_separate(self):
        out = challenge(calculation=False, net_bps=-1, risk_bps=11, fee_cents=31)
        self.assertEqual(out["result"]["failed"], ["calculation", "net", "risk", "cost"])
        for key in ("calculation", "net_bps", "fee_cents", "risk_bps"):
            with self.subTest(field=key), self.assertRaises(ValueError):
                challenge(**{key: 1.0})

    def test_no_self_verification_or_future_validation(self):
        for patch in (dict(reviewer="new"), dict(run_id="baseline"), dict(source_ref="ref:candidate"),
                      dict(received_at=at(9)), dict(started_at=at(6)), dict(comparison_digest="other")):
            with self.subTest(patch=patch), self.assertRaises(ValueError):
                challenge(**patch)
        comp = comparison()
        proof = evidence(comp)
        trusted = pins(comparison=comp, validation=proof)
        with self.assertRaisesRegex(ValueError, "REVISED"):
            exp.assess_challenger(ctx(8), comp, dict(proof, selection_bps=99), trusted=trusted)

    def test_repeat_is_deterministic_and_inputs_are_detached(self):
        left, right = pair()
        before = deepcopy([left, right])
        out = exp.compare_methods(ctx(6), left, right)
        self.assertEqual(out, exp.compare_methods(ctx(6), left, right))
        out["candidate"]["run"]["outcomes"].clear()
        self.assertEqual([left, right], before)
