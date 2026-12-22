"""Isolated receiver fixtures. No application boot or external data."""
import copy
import hashlib
import json
import sqlite3
import unittest

from domains.investment import feedback


START = "2025-01-02T09:30:00-05:00"
DECISION = "2025-01-02T10:00:00-05:00"
END = "2025-01-03T16:00:00-05:00"
REVIEW = "2025-01-06T09:30:00-05:00"
READ = "2025-02-03T09:00:00-05:00"
LATER = "2025-03-03T09:00:00-05:00"


def digest(value):
    wire = json.dumps(value, sort_keys=True, ensure_ascii=False, separators=(",", ":")).encode()
    return hashlib.sha256(wire).hexdigest()


def card_fixture():
    plan = dict(id="hyp-1", version="v1", statement="Disclosed units rise",
                measure="units", target="10", falsifier="units below 10",
                reviewer="review desk", data_ref="unit-release-v2",
                start=START, end=END, review_at=REVIEW)
    return dict(judgment_id="card-1", version=1, visible_at=START, received_at=START,
                effective_at=START, published_at=START,
                card=dict(judgment_id="card-1", decision_at=START, valid_until=REVIEW,
                          path="value", instrument_id="PERM1",
                          hypothesis=dict(plan=plan, plan_sha256=digest(plan))))


def result_fixture(req, ref, outcome):
    return dict(source_ref=ref, available_at=END, request_id=req["request_id"],
                experiment_id="trial-" + ref, experiment_version="protocol-1",
                hypothesis_id="hyp-1", hypothesis_version="v1",
                plan_sha256=digest(req["plan"]), tested_plan=copy.deepcopy(req["plan"]),
                instrument_id="PERM1", outcome=outcome, finding="observed fixture result",
                limitations=["one period"], next_step="inspect the disclosure")


def period_fixture(period_id="p1", decision=DECISION, end=END):
    """Independent 100-name eligibility roster, 90-name batch and three frozen reports."""
    keys = ("research", "quant", "joint")
    refs = {arm: f"{period_id}-{arm}-report" for arm in keys}
    versions = {arm: arm + "-v1" for arm in keys}
    basis = dict(decision_at=decision, end_at=end, universe_ref=period_id + "-pool",
                 benchmark_ref="benchmark-v1", cost_ref="fees-v2", rebalance_ref="daily-close",
                 currency="USD", return_unit="fraction")
    period = dict(basis, period_id=period_id, research_ref=period_id + "-cards",
                  score_ref=period_id + "-batch", result_refs=refs, arm_versions=versions)
    members = [f"ID{i:03}" for i in range(100)]
    sources = {}
    def add(kind, ref, at, **data):
        sources[kind, ref] = dict(data, source_ref=ref, available_at=at, period_id=period_id)

    add("universe", basis["universe_ref"], decision, decision_at=decision,
        eligible=members, ineligible=["DELISTED"], unknown=[],
        candidate_ids=members + ["DELISTED"], candidate_set_complete=True)
    for kind, ref, ids in (("research_coverage", period["research_ref"], members),
                           ("score_batch", period["score_ref"], members[:90])):
        add(kind, ref, decision, members=ids, universe_ref=period["universe_ref"], decision_at=decision)
    choices = (["ID000", "ID001"], ["ID001", "ID003"], ["ID003"])
    for arm, selected, amount in zip(keys, choices, ("0.020", "-0.007", "0.016")):
        add("period_result", refs[arm], end, **basis, arm=arm, arm_version=versions[arm],
            research_ref=period["research_ref"], score_ref=period["score_ref"],
            sample=members[:90], selected=selected, net_return=amount, benchmark_return="0.001",
            limitations=["single observed interval"])
    return period, sources


class FeedbackTests(unittest.TestCase):
    def setUp(self):
        self.db = sqlite3.connect(":memory:")
        self.addCleanup(self.db.close)
        feedback.install(self.db)
        self.db.execute("BEGIN")
        self.card = card_fixture()
        self.sources = {("reviewed_card", "card-1"): self.card}
        self.reads = []

    def resolve(self, kind, ref, *, as_of, read_at):
        self.reads.append((kind, as_of, read_at))
        return copy.deepcopy(self.sources.get((kind, ref)))

    def submit(self, **overrides):
        args = dict(run_id="run-1", card_id="card-1", version=1, experiment_version="protocol-1",
                    as_of=DECISION, read_at=READ, resolve=self.resolve)
        return feedback.submit(self.db, **(args | overrides))

    def attach(self, req, ref, outcome, **fields):
        self.sources["experiment_result", ref] = result_fixture(req, ref, outcome) | fields
        return feedback.attach(self.db, req["request_id"], ref, as_of=REVIEW, read_at=READ,
                               resolve=self.resolve)

    def history(self, as_of=REVIEW, read_at=READ):
        return feedback.history(self.db, "card-1", as_of=as_of, read_at=read_at,
                                authorize_read=lambda kind, ref, **clock: (kind, ref) in self.sources)

    def period(self):
        period, sources = period_fixture()
        self.sources.update(sources)
        return period

    def compare(self, period, as_of=REVIEW):
        return feedback.compare_period(period, as_of=as_of, read_at=READ, resolve=self.resolve)

    def test_S02_18_ok(self):
        record = self.submit()
        self.assertEqual(record["status"], "accepted")
        self.assertEqual(record["plan"]["data_ref"], "unit-release-v2")
        self.assertEqual(self.submit(card_id="missing")["reason"], "reviewed_card_version_unavailable")
        del self.card["card"]["hypothesis"]["plan"]["reviewer"]
        self.assertEqual(self.submit()["reason"], "incomplete_or_unbound_test_plan")

    def test_S02_18_error(self):
        record = self.submit()
        for name in ("score", "scores", "target_weight", "order", "quantity"):
            self.assertNotIn(name, record)
        self.assertEqual([call[0] for call in self.reads], ["reviewed_card"])
        with self.assertRaises(TypeError):
            self.submit(approved=True)
        self.card["card"]["withdrawn"] = True
        self.assertEqual(self.submit()["reason"], "card_inactive")

    def test_S02_18_acceptance(self):
        first = self.submit()
        self.assertEqual(self.submit(read_at=LATER), first)
        self.assertEqual(len(self.history()), 1)
        self.card["card"]["instrument_id"] = "other"
        with self.assertRaisesRegex(ValueError, "immutable"):
            self.submit()
        self.assertEqual(self.history()[0]["instrument_id"], "PERM1")

    def test_S02_19_ok(self):
        req = self.submit()
        for outcome in ("supported", "not_supported", "indeterminate"):
            result = self.attach(req, outcome, outcome)
            self.assertEqual((result["assessment"], result["next_step"]), (outcome, "inspect the disclosure"))
            self.assertEqual(result["mismatches"], [])

    def test_S02_19_error(self):
        req = self.submit()
        wrong_plan = req["plan"] | {"measure": "price"}
        for field, value in (("experiment_version", "v2"), ("tested_plan", wrong_plan),
                             ("request_id", "other"), ("hypothesis_id", "another")):
            with self.subTest(field=field):
                result = self.attach(req, field, "supported", **{field: value})
                self.assertEqual(result["assessment"], "indeterminate")
                self.assertIn(field, result["mismatches"])

    def test_S02_19_acceptance(self):
        req = self.submit()
        failure = self.attach(req, "failure", "failed", finding="sample missing")
        self.assertEqual(failure["assessment"], "indeterminate")
        self.attach(req, "follow-up", "not_supported")
        self.assertEqual(self.attach(req, "failure", "failed", finding="sample missing"), failure)
        self.db.commit()
        by_ref = {f["result_ref"]: f for f in self.history()[0]["feedback"]}
        self.assertEqual(set(by_ref), {"failure", "follow-up"})
        self.assertEqual(by_ref["failure"]["finding"], "sample missing")
        self.assertEqual(by_ref["failure"]["outcome"], "failed")

    def test_S02_20_ok(self):
        p = self.period()
        report = self.compare(p)
        self.assertEqual(report["status"], "comparable_common_sample")
        self.assertEqual(report["differences"]["research"], dict(added=["ID003"], lost=["ID000", "ID001"],
                                                               net_count=-1, net_return_delta="-0.004"))
        self.assertEqual(report["differences"]["quant"]["net_return_delta"], "0.023")
        self.assertEqual(report["arms"]["joint"]["limitations"], ["single observed interval"])
        self.sources["period_result", "p1-joint-report"]["failure"] = "measurement_failed"
        failed = self.compare(p)
        self.assertIn("measurement_failed", failed["arms"]["joint"]["gaps"])
        self.assertNotIn("net_return_delta", failed["differences"]["quant"])

    def test_S02_20_error(self):
        p = self.period()
        self.sources["period_result", "p1-research-report"]["sample"].append("ID090")
        report = self.compare(p)
        self.assertEqual(report["status"], "not_comparable")
        self.assertEqual(report["coverage"]["research_only"], [f"ID{i:03}" for i in range(90, 100)])
        self.assertIn("not_common_sample", report["arms"]["research"]["gaps"])
        self.assertNotIn("net_return_delta", report["differences"]["research"])

    def test_S02_20_acceptance(self):
        first = self.period()
        second, sources = period_fixture("p2", END, REVIEW)
        self.sources.update(sources)
        del self.sources["score_batch", "p2-batch"]
        reports = feedback.compare_periods([first, second], as_of=REVIEW, read_at=READ, resolve=self.resolve)
        a, b = (reports[k]["coverage"] for k in ("p1", "p2"))
        self.assertEqual((a["scored"], a["denominator"], len(a["common_sample"])), (90, 100, 90))
        self.assertEqual(a["missing_scores"], [f"ID{i:03}" for i in range(90, 100)])
        self.assertFalse(a["missing_batch"])
        self.assertEqual(a["ineligible"], ["DELISTED"])
        self.assertTrue(b["missing_batch"])
        self.assertIsNone(b["missing_scores"])
        self.assertEqual(b["denominator"], 100)
        self.assertIn("missing_score_batch", reports["p2"]["arms"]["quant"]["gaps"])
        self.assertEqual(reports["p2"]["arms"]["research"]["net_return"], "0.020")

    def test_receipt_clocks_rollback_and_access(self):
        req = self.submit()
        self.attach(req, "a", "supported")
        self.assertEqual(self.history(read_at=REVIEW), [])
        self.assertEqual(self.history(as_of=DECISION)[0]["feedback"], [])
        self.assertEqual(self.reads[0][1:], ("2025-01-02T15:00:00.000000+00:00",
                                             "2025-02-03T14:00:00.000000+00:00"))
        def revoked(*args, **kwargs):
            raise PermissionError("revoked at actual read")
        with self.assertRaises(PermissionError):
            self.submit(resolve=revoked)
        self.db.rollback()
        self.assertEqual(self.history(), [])
        with self.assertRaisesRegex(ValueError, "transaction"):
            self.submit()

    def test_unavailable_or_expired_card_and_wrong_clocks(self):
        self.assertEqual(self.submit(as_of=REVIEW)["reason"], "card_inactive")
        self.card["received_at"] = END
        self.assertEqual(self.submit()["reason"], "card_inactive")
        for value in ("2025-01-01T01:01:01", LATER):
            with self.assertRaises(ValueError):
                self.submit(as_of=value)

    def test_early_future_or_mutated_result(self):
        req = self.submit()
        early = self.attach(req, "early", "supported", available_at=DECISION)
        self.assertIn("observation_window_incomplete", early["mismatches"])
        self.assertEqual(early["assessment"], "indeterminate")
        with self.assertRaisesRegex(ValueError, "unavailable"):
            self.attach(req, "late", "supported", available_at=LATER)
        with self.assertRaisesRegex(ValueError, "immutable"):
            self.attach(req, "early", "not_supported")
        self.assertEqual(len(self.history()[0]["feedback"]), 1)

    def test_period_bindings(self):
        p = self.period()
        original = self.sources["period_result", "p1-joint-report"]
        for field, value in (("cost_ref", "free"), ("rebalance_ref", "monthly"), ("end_at", REVIEW),
                             ("benchmark_ref", "other"), ("arm_version", "v2"), ("score_ref", "stale")):
            with self.subTest(field=field):
                self.sources["period_result", "p1-joint-report"] = original | {field: value}
                result = self.compare(p)
                self.assertEqual(result["status"], "not_comparable")
                self.assertIn("result_basis_mismatch", result["arms"]["joint"]["gaps"])
        self.sources["period_result", "p1-joint-report"] = original | {"benchmark_return": "0.002"}
        self.assertIn("benchmark_result_mismatch", self.compare(p)["limitations"])

    def test_coverage_time_empty_batch_and_empty_universe(self):
        p = self.period()
        batch = self.sources["score_batch", "p1-batch"]
        batch["available_at"] = END
        self.assertTrue(self.compare(p)["coverage"]["missing_batch"])
        batch.update(available_at=DECISION, members=[])
        empty = self.compare(p)
        self.assertEqual(empty["coverage"]["scored"], 0)
        self.assertFalse(empty["coverage"]["missing_batch"])
        self.assertEqual(len(empty["coverage"]["missing_scores"]), 100)
        self.sources["universe", "p1-pool"].update(eligible=[], candidate_ids=["DELISTED"])
        self.assertEqual(self.compare(p)["coverage"]["denominator"], 0)
        del self.sources["universe", "p1-pool"]
        self.assertIsNone(self.compare(p)["coverage"])

    def test_wrong_member_duplicate_and_wrong_period(self):
        p = self.period()
        batch = self.sources["score_batch", "p1-batch"]
        batch["members"].extend(["DELISTED", "UNIDENTIFIED"])
        cover = self.compare(p)["coverage"]
        self.assertEqual(cover["outside_universe"], ["UNIDENTIFIED"])
        self.assertEqual(cover["scored"], 90)
        batch["members"].append("ID000")
        with self.assertRaisesRegex(ValueError, "duplicate"):
            self.compare(p)
        batch.update(members=[], period_id="p2")
        with self.assertRaisesRegex(ValueError, "period"):
            self.compare(p)

    def test_return_precision_and_missing_outcomes(self):
        p = self.period()
        observed = self.sources["period_result", "p1-joint-report"]
        for value in (0.02, "1e-3", "NaN", True):
            observed["net_return"] = value
            with self.assertRaisesRegex(ValueError, "fixed-point"):
                self.compare(p)
        observed["net_return"] = "0.0200000000000000000000000000000000000001"
        report = self.compare(p)
        self.assertEqual(report["differences"]["research"]["net_return_delta"],
                         "0.0000000000000000000000000000000000000001")
        self.assertIn("observation_window_incomplete", self.compare(p, DECISION)["limitations"])
        del self.sources["period_result", "p1-research-report"]
        partial = self.compare(p)
        self.assertIn("missing_result", partial["arms"]["research"]["gaps"])
        self.assertNotIn("net_return_delta", partial["differences"]["quant"])

    def test_partial_universe_preserves_unknown_eligibility(self):
        p = self.period()
        pool = self.sources["universe", "p1-pool"]
        pool["candidate_set_complete"] = False
        self.assertIsNone(self.compare(p)["coverage"]["denominator"])
        pool.update(candidate_set_complete=True, unknown=["UNKNOWN"])
        with self.assertRaisesRegex(ValueError, "eligibility roster"):
            self.compare(p)
        pool["candidate_ids"].append("UNKNOWN")
        report = self.compare(p)
        self.assertEqual(report["coverage"]["unknown_eligibility"], ["UNKNOWN"])
        self.assertEqual(report["coverage"]["known_eligible"], 100)
        self.assertIsNone(report["coverage"]["denominator"])
        self.assertEqual(report["status"], "not_comparable")

    def test_saved_results_obey_actual_read_permission(self):
        req = self.submit()
        self.attach(req, "withdrawn-license", "not_supported")
        checks = []
        def access(kind, ref, *, read_at):
            checks.append((kind, ref, read_at))
            return kind != "experiment_result"
        with self.assertRaises(PermissionError):
            feedback.history(self.db, "card-1", as_of=REVIEW, read_at=LATER, authorize_read=access)
        self.assertEqual(checks[-1], ("experiment_result", "withdrawn-license",
                                      "2025-03-03T14:00:00.000000+00:00"))

    def test_joint_ineligible_pick_has_no_list_differences(self):
        p = self.period()
        self.sources["universe", "p1-pool"].update(
            eligible=["A"], ineligible=["X"], candidate_ids=["A", "X"])
        for key in (("research_coverage", "p1-cards"), ("score_batch", "p1-batch")):
            self.sources[key]["members"] = ["A"]
        for arm, ref in p["result_refs"].items():
            self.sources["period_result", ref].update(
                sample=["A"], selected=["X"] if arm == "joint" else ["A"])
        report = self.compare(p)
        self.assertEqual(report["status"], "not_comparable")
        self.assertEqual(report["arms"]["joint"]["selected"], ["X"])
        self.assertIn("result_outside_coverage", report["arms"]["joint"]["gaps"])
        for baseline in ("research", "quant"):
            self.assertEqual(report["differences"][baseline], {"status": "not_computable"})

    def test_invalid_baseline_only_blocks_its_own_list_difference(self):
        p = self.period()
        research = self.sources["period_result", "p1-research-report"]
        research["sample"].append("ID090")  # eligible but outside the common sample
        research["selected"] = ["ID090", "ID000"]
        report = self.compare(p)
        self.assertEqual(report["differences"]["research"], {"status": "not_computable"})
        self.assertEqual(report["arms"]["research"]["selected"], ["ID090", "ID000"])
        self.assertEqual(report["differences"]["quant"],
                         dict(added=[], lost=["ID001"], net_count=-1))

    def test_retry_across_runs_keeps_one_request_and_both_attempts(self):
        first = self.submit()
        second = self.submit(run_id="run-2", read_at=LATER)
        self.assertEqual((first["status"], second["status"]), ("accepted", "accepted"))
        self.assertEqual(second["request_id"], first["request_id"])
        self.assertEqual(second["run_id"], "run-2")
        self.assertEqual(self.submit(run_id="run-2", read_at=LATER), second)
        self.assertEqual([r["request_id"] for r in self.history(read_at=LATER)], [first["request_id"]])
        for clock, expected in ((READ, ["run-1"]), (LATER, ["run-1", "run-2"])):
            attempts = self.history(read_at=clock)[0]["attempts"]
            self.assertEqual([a["run_id"] for a in attempts], expected)

    def test_request_identity_tracks_plan_card_and_protocol_versions(self):
        ids = [self.submit()["request_id"]]
        plan = self.card["card"]["hypothesis"]["plan"]
        plan["target"] = "12"
        self.card["card"]["hypothesis"]["plan_sha256"] = digest(plan)
        ids.append(self.submit()["request_id"])
        ids.append(self.submit(experiment_version="protocol-2")["request_id"])
        self.card["version"] = 2
        ids.append(self.submit(version=2)["request_id"])
        self.assertEqual(len(set(ids)), 4)

    def test_retry_of_legacy_request_preserves_its_id_and_feedback(self):
        card = self.card["card"]
        plan = card["hypothesis"]["plan"]
        key = digest(["research-validation/1", "old-run", "card-1", 1, "protocol-1"])
        row = dict(schema_version="1", request_id=key, run_id="old-run", card_id="card-1",
                   card_version=1, card_digest=digest(card), source_ref="card-1",
                   instrument_id="PERM1", path="value", plan=plan, plan_sha256=digest(plan),
                   experiment_version="protocol-1", status="accepted",
                   reason="validation_request_registered", as_of="2025-01-02T15:00:00.000000+00:00",
                   read_at="2025-02-03T14:00:00.000000+00:00")
        self.db.execute("INSERT INTO inv_feedback_requests VALUES (?,?,?,?,?)",
                        (key, "card-1", row["as_of"], row["read_at"], json.dumps(row)))
        self.attach(row, "old-result", "not_supported")
        self.assertEqual(self.submit(read_at=LATER)["request_id"], key)
        record, = self.history(read_at=LATER)
        self.assertEqual([a["run_id"] for a in record["attempts"]], ["old-run", "run-1"])
        self.assertEqual(record["feedback"][0]["result_ref"], "old-result")

    def test_submit_rejects_inconsistent_publication_and_inactive_versions(self):
        for change in (dict(version=True), dict(state="withdrawn"), dict(received_at=START, published_at=DECISION),
                       dict(visible_at=START, received_at=DECISION)):
            with self.subTest(change=change):
                self.sources["reviewed_card", "card-1"] = self.card | change
                self.assertEqual(self.submit()["status"], "rejected")
        self.assertEqual(self.history(), [])

    def test_reassessment_does_not_credit_previous_card_results_to_new_version(self):
        first = self.submit()
        self.card["version"] = 2
        self.card["card"]["reason"] = "revised evidence"
        second = self.submit(version=2, run_id="recheck")
        for field, stale in (("card_version", 1), ("card_version", True), ("card_id", "other"),
                             ("card_digest", first["card_digest"])):
            with self.subTest(field=field, stale=stale):
                result = self.attach(second, f"{field}-{stale}", "supported", **{field: stale})
                self.assertEqual(result["assessment"], "indeterminate")
                self.assertIn(field, result["mismatches"])
        self.attach(first, "old-failure", "failed")
        self.attach(second, "new-finding", "not_supported", card_id="card-1",
                    card_version=2, card_digest=second["card_digest"])
        versions = {r["card_version"]: r["feedback"] for r in self.history()}
        self.assertEqual([r["result_ref"] for r in versions[1]], ["old-failure"])
        self.assertEqual(len(versions[2]), 5)
        self.assertEqual({r["assessment"] for r in versions[2]}, {"indeterminate", "not_supported"})

    def test_late_feedback_is_hidden_until_readable_then_retry_is_stable(self):
        req = self.submit()
        row = result_fixture(req, "late", "not_supported") | {"first_readable_at": READ}
        self.sources["experiment_result", "late"] = row
        def attach(cutoff):
            return feedback.attach(self.db, req["request_id"], "late", as_of=cutoff, read_at=LATER,
                                   resolve=self.resolve)
        with self.assertRaisesRegex(ValueError, "unavailable"):
            attach(REVIEW)
        self.assertEqual(self.history(read_at=LATER)[0]["feedback"], [])
        first = attach(READ)
        self.assertEqual(attach(LATER), first)
        self.assertEqual(self.history(read_at=LATER)[0]["feedback"], [])
        self.assertEqual(self.history(as_of=READ, read_at=LATER)[0]["feedback"], [first])

    def test_late_batch_and_late_return_use_separate_cutoffs(self):
        p = self.period()
        batch = self.sources["score_batch", "p1-batch"]
        batch["first_readable_at"] = END
        early = self.compare(p)
        self.assertTrue(early["coverage"]["missing_batch"])
        self.assertIsNone(early["coverage"]["missing_scores"])
        batch["first_readable_at"] = DECISION
        self.sources["period_result", "p1-joint-report"]["processed_at"] = READ
        report = self.compare(p)
        self.assertEqual(report["coverage"]["scored"], 90)
        self.assertIn("missing_result", report["arms"]["joint"]["gaps"])
        self.assertNotIn("net_return_delta", report["differences"]["research"])
        self.assertEqual(self.compare(p, as_of=READ)["status"], "comparable_common_sample")

    def test_failed_arm_without_selections_preserves_other_arms_and_retry(self):
        p = self.period()
        failed = self.sources["period_result", "p1-joint-report"]
        original = failed.copy()
        failed.update(failure="inputs_unavailable")
        for field in ("sample", "selected", "net_return", "benchmark_return"):
            del failed[field]
        report = self.compare(p)
        self.assertIn("inputs_unavailable", report["arms"]["joint"]["gaps"])
        self.assertEqual(report["arms"]["research"]["net_return"], "0.020")
        self.assertEqual(report["differences"]["quant"], {"status": "not_computable"})
        self.assertEqual(report["status"], "not_comparable")
        self.sources["period_result", "p1-joint-report"] = original
        self.assertEqual(self.compare(p)["status"], "comparable_common_sample")

    def test_incomplete_or_late_card_cannot_register_a_request(self):
        self.card["first_readable_at"] = END
        self.assertEqual(self.submit()["status"], "rejected")
        self.card["card"]["hypothesis"]["plan"] = None
        self.assertEqual(self.submit(as_of=END)["reason"], "incomplete_or_unbound_test_plan")
        self.assertEqual(self.history(), [])

    def test_restored_receipts_cannot_move_result_across_requests_or_clocks(self):
        first = self.submit()
        second = self.submit(experiment_version="protocol-2")
        self.attach(first, "failure", "failed")
        for column, value in (("parent", second["request_id"]), ("as_of", first["as_of"])):
            with self.subTest(column=column):
                self.db.execute("SAVEPOINT restore")
                self.db.execute(f"UPDATE inv_feedback_results SET {column}=?", (value,))
                with self.assertRaises(ValueError):
                    self.history()
                self.db.execute("ROLLBACK TO restore")
                self.db.execute("RELEASE restore")
        by_id = {r["request_id"]: r["feedback"] for r in self.history()}
        self.assertEqual(by_id[second["request_id"]], [])
        self.assertEqual(by_id[first["request_id"]][0]["outcome"], "failed")

    def test_restored_test_plan_must_still_match_its_digest(self):
        req = self.submit()
        changed = copy.deepcopy(req)
        changed["plan"]["target"] = "999"
        self.db.execute("SAVEPOINT restore")
        self.db.execute("UPDATE inv_feedback_requests SET body=?", (json.dumps(changed),))
        with self.assertRaises(ValueError):
            self.attach(req, "a", "supported")
        self.db.execute("ROLLBACK TO restore")
        self.assertEqual(self.history()[0]["feedback"], [])
        self.assertEqual(self.attach(req, "a", "supported")["assessment"], "supported")
