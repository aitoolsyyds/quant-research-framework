"""Synthetic documents for read-only S08 audits. No genuine decisions or transitions."""
import unittest
from copy import deepcopy

from domains.control.contracts import digest
from domains.performance import experiments as exp, lifecycle as life
from test_performance_experiments import (at, cases, challenge, change, clocks, ctx, entry,
                                          evidence, impact, pins, plan, run)


SCOPE = dict(account_id="acct", strategy_id="long", config_id="config-1", mode="trial", currency="USD")


def terms():
    return dict(proposal_id="p", revision=1, supersedes=None, reason="review accuracy",
                created_at=at(9), risks=["coverage"], rollback_plan="restore-0",
                disable_plan="disable-1", task_id="task", data_refs=["inputs:1"],
                fee_limit_cents=2, window_start=at(16), window_end=at(18))


def decision(version, scope="shadow", **overrides):
    day = 10 if scope == "shadow" else 15
    row = dict(event_id="fixture:" + scope, decision_id="case:" + scope, revision=1,
               actor="synthetic-role", subject="acct", scope="strategy." + scope,
               object_id="p", object_version=version, max_minor=2, currency="USD",
               disposition="grant", source_sha256=digest(["synthetic", scope, version]),
               issued_at=at(day), recorded_at=at(day), valid_from=at(day), expires_at=at(20))
    return dict(row, **overrides)


def review(*, decisions=None, previous=None, spec=None, diff=None, assessment=None, day=10):
    diff = impact() if diff is None else diff
    assessment = challenge() if assessment is None else assessment
    return life.review_proposal(ctx(day), diff, assessment, spec or terms(), previous=previous,
                                decisions=decisions, trusted=pins(impact=diff, challenge=assessment,
                                                                decisions=decisions, previous=previous))


def proposal():
    return review(decisions=[decision(review()["proposal_digest"])])


def receipt(p):
    def arm(version, qty):
        return dict(version=version, run_id="eval:" + version, source_ref="file:" + version,
                    price_cents=1050, fee_cents=0, qty=qty)
    return dict(proposal_digest=p["proposal_digest"], decision_ref="fixture:shadow", task_id="task",
                position_id="snapshot", instrument_id="permanent-9", source_ref="shadow-task",
                evidence_type="fixture", started_at=at(11), read_only=True, fee_cents=2,
                data_refs=["inputs:1"], current=arm("v0", 10), candidate=arm("v1", 11),
                anomalies=[], applicable=True, target_before=digest("target"), target_after=digest("target"),
                ledger_before=digest("book"), ledger_after=digest("book"), **clocks(12))


def shadow(p, **changes):
    record = dict(receipt(p), **changes)
    trusted = pins(proposal=p, receipt=record, decisions=[decision(p["proposal_digest"])])
    return life.review_shadow(ctx(12), p, record, trusted=trusted)


def drill():
    manifest = dict(files={"state": digest("backup")}, dependencies={"policy": digest("policy-1")})
    return dict(scope=dict(SCOPE), source_ref="recovery:1", old_version="v0", new_version="v1", old_format="old",
                new_format="new", backup_id="saved", copy_id="offline", active_id="current",
                active_before=digest("live"), active_after=digest("live"), steps=["load", "compare"],
                rollback_plan="restore-0", disable_plan="disable-1", disable_verified=True,
                migration_passed=True, irreversible=[], rollback_condition="checksum mismatch",
                backup=manifest, restored=deepcopy(manifest), started_at=at(11), **clocks(13))


def recovery(**changes):
    row = dict(drill(), **changes)
    return life.review_recovery(ctx(13), row, trusted=pins(drill=row))


def drift():
    policy = dict(rule_version="drift-1", frozen_at=at(3), min_samples=2, fields=["shares", "gp"],
                  missing_bps=5000, score_delta=3, net_delta_bps=10)

    def window(d):
        samples = [dict(observation_id=str(i), instrument_id="permanent-9", at=at(i),
                        available_at=at(i), missing=[], score=5, net_bps=10) for i in (d, d + 1)]
        return dict(scope=dict(SCOPE), source_ref="window:" + str(d), start=at(d), end=at(d+2),
                    observations=samples)
    return policy, window(1), window(3)


def issue():
    return dict(event_id="failure", issue_id="issue", error_code="bad_release", location="field",
                evidence="failed-example", impact="ranking", priority="high", owner="owner",
                recovery_condition="rerun original", measure="disable", next_step="recheck",
                case_id="broken-1", opened_at=at(1))


def retest(d=2, **changes):
    record = dict(event_id="test:" + str(d), issue_digest=digest(issue()), case_id="broken-1",
                  fix_ref="fix:" + str(d), fix_by="editor", fixed_at=at(d), tested_at=at(d+1),
                  retest_result="passed", retest_evidence="check:" + str(d), tester="other",
                  **clocks(d+1))
    return dict(record, **changes)


def issues(*attempts):
    rows = list(attempts)
    return life.review_issue(ctx(10), issue(), rows, trusted=pins(issue=issue(), attempts=rows))


def cutover(action="adopt", *, verify=None, observation=None, shadow_changes=None, drill_changes=None):
    p = proposal()
    sh = shadow(p, **(shadow_changes or {}))
    rec = recovery(**(drill_changes or {}))
    version = p["proposal_digest"]
    proof = dict(proposal_digest=version, shadow_digest=sh["sha256"], recovery_digest=rec["sha256"],
                 reviewer="reviewer-2", run_id="check-2", source_ref="check-2-file",
                 evidence_type="fixture", result="passed", **clocks(14))
    proof.update(verify or {})
    history = [decision(digest([version, digest(proof)]), action)]
    event = dict(action=action, proposal_digest=version, verification_digest=digest(proof),
                 decision_ref=history[0]["event_id"], evidence_type="fixture", source_ref="transition",
                 run_id="rollout", switched_at=at(16), old_version="v0", active_version="v1",
                 migration="passed", recovery_ref=None, **clocks(17),
                 affected_results=[dict(result_id="old", version="v0", source_ref="old-record",
                                        created_at=at(13))],
                 next_task=dict(task_id="next", version="v1", started_at=at(17), source_ref="next-file",
                                run_id="consumer", proposal_digest=version, evidence_type="fixture", **clocks(17)))
    if action != "adopt":
        event.update(active_version=None, next_task=None, migration="not_applicable", recovery_ref="off")
    event.update(observation or {})
    return dict(proposal=p, event=event, shadow=sh, recovery=rec, decisions=history, verification=proof)


def audit(records):
    return life.audit_transition(ctx(18), **records, trusted=pins(**records, usage=records["event"]["next_task"]))


class LifecycleTests(unittest.TestCase):
    def test_S08_06_ok(self):
        draft = review()
        self.assertEqual(draft["status"], "pending")
        self.assertEqual(proposal()["status"], "approved")
        deny = decision(draft["proposal_digest"], disposition="deny")
        self.assertEqual(review(decisions=[deny])["status"], "rejected")
        self.assertEqual(proposal()["effect"], "none")

    def test_S08_06_error(self):
        version = review()["proposal_digest"]
        for edits in (dict(fee_limit_cents=1), dict(data_refs=["private"]), dict(risks=["other"])):
            with self.subTest(edits=edits), self.assertRaisesRegex(ValueError, "DECISION_BINDING"):
                review(spec=dict(terms(), **edits), decisions=[decision(version)])

    def test_S08_06_acceptance(self):
        old = proposal()
        spec = dict(terms(), revision=2, supersedes=old["proposal_digest"], created_at=at(10))
        v2 = dict(entry(), entry_id="e2", version="v2", origin_ref="paper:v2", replaces="e1",
                  change_reason="revision", **clocks(2))
        cat = exp.candidate_catalog(ctx(2), [entry(), v2])
        diff = exp.assess_impact(ctx(2), cat, "e2", change(), impact()["affected"])
        design = plan()
        design["candidate"]["version"] = "v2"
        bench = exp.freeze_benchmark(ctx(3), cat, "e2", design, cases())
        base = exp.score_baseline(ctx(5), bench, run(bench, "baseline"))
        comp = exp.compare_methods(ctx(6), base, run(bench, "candidate"))
        proof = evidence(comp)
        assessment = exp.assess_challenger(ctx(8), comp, proof, trusted=pins(comparison=comp, validation=proof))
        args = dict(previous=old, spec=spec, diff=diff, assessment=assessment)
        self.assertEqual(review(**args)["status"], "pending")
        with self.assertRaisesRegex(ValueError, "DECISION_BINDING"):
            review(**args, decisions=[decision(old["proposal_digest"])])

    def test_latest_decision_pins_revision_expiry_and_amount(self):
        grant = decision(review()["proposal_digest"])
        revoke = dict(grant, revision=2, disposition="revoke", event_id="revoked")
        self.assertEqual(review(decisions=[grant, revoke])["status"], "revoked")
        self.assertEqual(review(decisions=[dict(grant, max_minor=1)])["status"], "not_applicable")
        self.assertEqual(review(day=20, decisions=[grant])["status"], "not_applicable")
        for history in ([revoke], [grant, grant], [dict(grant, recorded_at=at(11))],
                        [dict(grant, subject="another-account")], [dict(grant, revision=True)]):
            with self.subTest(history=history), self.assertRaises(ValueError):
                review(decisions=history)

    def test_no_unpinned_approval_or_eligibility_from_rejected_challenge(self):
        with self.assertRaisesRegex(ValueError, "DECISIONS_UNVERIFIED"):
            life.review_proposal(ctx(10), impact(), challenge(), terms(),
                                 decisions=[decision(review()["proposal_digest"])],
                                 trusted=pins(impact=impact(), challenge=challenge()))
        weak = challenge(selection_bps=0)
        self.assertEqual(review(assessment=weak)["status"], "blocked")
        pending = exp.assess_impact(ctx(2), exp.candidate_catalog(ctx(1), [entry()]), "e1", change(), {})
        self.assertIn("unresolved_impact", review(diff=pending)["gaps"])

    def test_S08_07_ok(self):
        p = proposal()
        result = shadow(p)
        self.assertTrue(result["applicable"])
        self.assertEqual(result["delta"], dict(qty=1, price_cents=0, fee_cents=0))
        self.assertEqual(shadow(p, anomalies=["late"])["status"], "review")

    def test_S08_07_error(self):
        p = proposal()
        out = shadow(p, fee_cents=3, data_refs=["extra"], candidate=None)
        self.assertEqual(out["status"], "stopped")
        self.assertEqual(out["issues"], ["budget_exceeded", "data_scope"])
        self.assertIsNone(out["delta"])

    def test_S08_07_acceptance(self):
        p = proposal()
        original = receipt(p)
        before = deepcopy(original)
        original["candidate"]["qty"] = 17
        trusted = pins(proposal=p, receipt=original, decisions=[decision(p["proposal_digest"])])
        result = life.review_shadow(ctx(12), p, original, trusted=trusted)
        self.assertEqual(result["delta"]["qty"], 7)
        self.assertEqual(result["effect"], "none")
        for key in ("target_before", "target_after", "ledger_before", "ledger_after", "current"):
            self.assertEqual(original[key], before[key])
        self.assertEqual(shadow(p, target_after=digest("changed"))["status"], "stopped")
        self.assertEqual(shadow(p, ledger_after=digest("changed"))["status"], "stopped")

    def test_shadow_grant_revoked_after_proposal(self):
        p = proposal()
        grant = decision(p["proposal_digest"])
        revoke = dict(grant, event_id="revoke", revision=2, issued_at=at(11), recorded_at=at(11),
                      valid_from=at(11), disposition="revoke")
        trusted = pins(proposal=p, receipt=receipt(p), decisions=[grant, revoke])
        with self.assertRaisesRegex(ValueError, "SHADOW_AUTHORITY_CHANGED"):
            life.review_shadow(ctx(12), p, receipt(p), trusted=trusted)

    def test_shadow_rejects_missing_access_wrong_units_and_changed_approvals(self):
        p = proposal()
        self.assertEqual(shadow(p, read_only=1)["status"], "stopped")
        for changes in (dict(fee_cents=False), dict(price_cents=0), dict(qty=1.5),
                        dict(version="v2"), dict(run_id="eval:v0")):
            with self.subTest(changes=changes), self.assertRaises(ValueError):
                shadow(p, candidate=dict(receipt(p)["candidate"], **changes))
        with self.assertRaises(ValueError):
            shadow(review())
        with self.assertRaises(ValueError):
            shadow(p, started_at=at(9))

    def test_S08_08_ok(self):
        out = recovery()
        self.assertEqual(out["status"], "verified")
        self.assertTrue(out["rollback_verified"])
        self.assertEqual(out["drill"]["rollback_condition"], "checksum mismatch")

    def test_S08_08_error(self):
        out = recovery(irreversible=["external-state"])
        self.assertFalse(out["rollback_verified"])
        self.assertEqual(out["status"], "disable_only")

    def test_S08_08_acceptance(self):
        record = drill()
        before = deepcopy(record)
        out = life.review_recovery(ctx(13), record, trusted=pins(drill=record))
        self.assertEqual(out["mismatches"], {})
        self.assertEqual(record, before)
        out["drill"]["restored"].clear()
        self.assertEqual(record, before)
        with self.assertRaisesRegex(ValueError, "ACTIVE_STATE_CHANGED"):
            recovery(active_after=digest("edited"))

    def test_recovery_rejects_in_place_or_partial_manifest(self):
        with self.assertRaisesRegex(ValueError, "DUPLICATE"):
            recovery(copy_id="current")
        restored = dict(files={"other": digest("backup")}, dependencies={"policy": digest("edited")})
        out = recovery(restored=restored)
        self.assertEqual(out["mismatches"], dict(files=["other", "state"], dependencies=["policy"]))
        self.assertFalse(out["rollback_verified"])
        self.assertEqual(recovery(migration_passed=False)["status"], "failed")

    def test_cannot_reuse_drill_or_drift_window_for_another_account(self):
        other = dict(SCOPE, account_id="elsewhere")
        with self.assertRaisesRegex(ValueError, "DRILL_BINDING"):
            recovery(scope=other)
        policy, history, current = drift()
        with self.assertRaisesRegex(ValueError, "WINDOW_SCOPE"):
            life.assess_drift(ctx(5), policy, history, dict(current, scope=other))

    def test_S08_09_ok(self):
        policy, history, current = drift()
        current["observations"][0].update(score=11, net_bps=-10)
        out = life.assess_drift(ctx(5), policy, history, current)
        self.assertEqual(out["alerts"], ["net_bps", "score"])
        self.assertEqual(out["metrics"]["net_bps"]["delta"], dict(numerator=-10, denominator=1))

    def test_S08_09_error(self):
        policy, history, current = drift()
        current["observations"].pop()
        out = life.assess_drift(ctx(5), policy, history, current)
        self.assertEqual(out["status"], "insufficient")
        self.assertIn("score", out["insufficient"])
        self.assertFalse(out["factor_invalidated"])

    def test_S08_09_acceptance(self):
        policy, history, current = drift()
        current["observations"][0].update(missing=["gp"], score=None)
        out = life.assess_drift(ctx(5), policy, history, current)
        self.assertEqual(out["alerts"], ["missing.gp"])
        self.assertEqual(out["insufficient"], ["score"])
        self.assertFalse(out["factor_invalidated"])

    def test_score_drift_uses_exact_decimal_threshold(self):
        policy, history, current = drift()
        policy["score_delta"] = "0.1"
        current["observations"][1]["score"] = "4.8"
        result = life.assess_drift(ctx(5), policy, history, current)
        self.assertEqual(result["alerts"], ["score"])
        self.assertEqual(result["metrics"]["score"]["delta"], dict(numerator=-1, denominator=10))

    def test_drift_rejects_posthoc_threshold_and_duplicate_or_future_observations(self):
        for changes in (dict(at=at(4)), dict(available_at=at(6)), dict(observation_id="2"),
                        dict(missing=["gp", "gp"]), dict(score=True)):
            policy, history, current = drift()
            current["observations"][0].update(changes)
            with self.subTest(changes=changes), self.assertRaises(ValueError):
                life.assess_drift(ctx(5), policy, history, current)
        policy, history, current = drift()
        with self.assertRaises(ValueError):
            life.assess_drift(ctx(5), dict(policy, frozen_at=at(4)), history, current)

    def test_S08_10_ok(self):
        output = issues(retest(retest_result="failed"), retest(4))
        self.assertEqual(output["status"], "closed")
        self.assertEqual(output["closure_ref"], "check:4")
        self.assertEqual(output["attempts"][0]["retest_result"], "failed")

    def test_S08_10_error(self):
        edit = retest(retest_result="not_run", tester=None, tested_at=None, retest_evidence=None)
        for attempt in (edit, retest(tester="owner"), retest(tester="editor"), retest(case_id="other")):
            with self.subTest(attempt=attempt):
                self.assertEqual(issues(attempt)["status"], "open")

    def test_S08_10_acceptance(self):
        out = issues(retest(retest_result="failed"))
        self.assertEqual(out["status"], "open")
        self.assertEqual(out["reasons"], ["retest_failed"])
        self.assertIsNone(out["closure_ref"])
        self.assertEqual(out["issue"], issue())

    def test_retest_replay_conflict_and_reopening(self):
        for attempt in (retest(retest_evidence="failed-example"), retest(issue_digest="other"),
                        retest(tested_at=at(2)), retest(received_at=at(11))):
            with self.assertRaises(ValueError):
                issues(attempt)
        with self.assertRaises(ValueError):
            issues(retest(), retest(4, retest_evidence="check:2"))
        self.assertEqual(issues(retest(), retest(4, retest_result="failed"))["status"], "open")

    def test_S08_11_ok(self):
        for action, outcome in (("adopt", "adopted"), ("disable", "disabled"), ("retire", "retired")):
            records = cutover(action)
            before = deepcopy(records)
            out = audit(records)
            self.assertEqual(out["outcome"], outcome)
            self.assertEqual(out["status"], "rehearsal")
            self.assertEqual(out["effect"], "none")
            self.assertFalse(out["real_adoption_evidenced"])
            self.assertEqual(out["rollback_plan"], "restore-0")
            self.assertEqual(records, before)

    def test_S08_11_error(self):
        failed = dict(migration="failed", next_task=None, active_version="v0", recovery_ref="restored")
        self.assertEqual(audit(cutover(observation=failed))["outcome"], "rolled_back")
        blocked = dict(irreversible=["lost-state"])
        self.assertEqual(audit(cutover(observation=failed, drill_changes=blocked))["status"], "stop_required")
        disabled = dict(failed, active_version=None, recovery_ref="stopped")
        self.assertEqual(audit(cutover(observation=disabled, drill_changes=blocked))["outcome"], "disabled")
        self.assertEqual(audit(cutover(observation=dict(failed, recovery_ref=None)))["status"], "stop_required")

    def test_S08_11_acceptance(self):
        out = audit(cutover())
        self.assertEqual(out["event"]["next_task"]["version"], "v1")
        self.assertEqual(out["old_results"]["old"]["version"], "v0")
        self.assertEqual(out["old_results"]["old"]["source_ref"], "old-record")
        for key in ("affected_results", "next_task"):
            records = cutover()
            if key == "affected_results":
                records["event"][key][0]["version"] = "v1"
            else:
                records["event"][key]["version"] = "v0"
            with self.assertRaises(ValueError):
                audit(records)

    def test_adoption_rejects_shadow_grant_and_revocation(self):
        records = cutover()
        records["decisions"] = [decision(records["proposal"]["proposal_digest"])]
        with self.assertRaises(ValueError):
            audit(records)
        records = cutover()
        grant = records["decisions"][0]
        records["decisions"].append(dict(grant, revision=2, disposition="revoke", event_id="revoked"))
        with self.assertRaises(ValueError):
            audit(records)

    def test_consumer_receipt_requires_separate_pin_and_run(self):
        records = cutover()
        with self.assertRaisesRegex(ValueError, "USAGE_UNVERIFIED"):
            life.audit_transition(ctx(18), **records, trusted=pins(**records))
        for edits in (dict(source_ref="transition"), dict(run_id="check-2"),
                      dict(started_at=at(15)), dict(proposal_digest="not-the-proposal"),
                      dict(evidence_type="real"), dict(received_at=at(18))):
            with self.subTest(edits=edits), self.assertRaises(ValueError):
                records = cutover()
                records["event"]["next_task"].update(edits)
                audit(records)

    def test_later_records_cannot_promote_an_illustrative_challenge(self):
        records = cutover(shadow_changes=dict(evidence_type="real"), verify=dict(evidence_type="real"),
                          observation=dict(evidence_type="real"))
        records["event"]["next_task"]["evidence_type"] = "real"
        with self.assertRaisesRegex(ValueError, "CHALLENGE_EVIDENCE_TYPE"):
            audit(records)

    def test_adoption_requires_independent_matching_verified_evidence(self):
        for changes in (dict(result="failed"), dict(reviewer="new"), dict(run_id="eval:v1"),
                        dict(source_ref="holdout:1"), dict(recovery_digest="edited"),
                        dict(shadow_digest="other"), dict(evidence_type="real")):
            with self.subTest(changes=changes), self.assertRaises(ValueError):
                audit(cutover(verify=changes))
        for name in ("shadow", "recovery", "verification"):
            records = cutover()
            records[name] = None
            with self.subTest(name=name), self.assertRaises(ValueError):
                audit(records)

    def test_no_adoption_with_bad_shadow_or_drill(self):
        with self.assertRaises(ValueError):
            audit(cutover(shadow_changes=dict(fee_cents=10)))
        with self.assertRaises(ValueError):
            audit(cutover(drill_changes=dict(migration_passed=False)))

    def test_drill_must_prove_the_exact_recovery_and_disable_plans(self):
        for edits in (dict(disable_verified=False), dict(rollback_plan="different"),
                      dict(disable_plan="other")):
            with self.subTest(edits=edits), self.assertRaises(ValueError):
                audit(cutover(drill_changes=edits))

    def test_cutover_outside_window_or_edited_evidence_rejected(self):
        for changes in (dict(switched_at=at(15)), dict(switched_at=at(18), **clocks(18)),
                        dict(received_at=at(19)), dict(evidence_type="real"), dict(migration="failed")):
            with self.subTest(changes=changes), self.assertRaises(ValueError):
                audit(cutover(observation=changes))
        records = cutover()
        trusted = pins(**records)
        records["event"]["next_task"]["task_id"] = "revised"
        with self.assertRaisesRegex(ValueError, "EVENT_UNVERIFIED_OR_REVISED"):
            life.audit_transition(ctx(18), **records, trusted=trusted)
