"""Synthetic tests of prediction, temporal exclusion, and independent evidence."""
from copy import deepcopy
from decimal import Decimal
import unittest

import test_quant_factors as fx
import test_quant_labels as lab
from domains.quant import evaluation as ev
from domains.quant.factors import read_scores
from domains.quant.labels import build_labels


RULES = dict(version="frozen-v1", group_count=2, tie_policy="block_spread", primary_metric="rank_ic",
             min_scores=3, min_pairs=3, min_coverage="0.75", min_group_labels=1)
NOW = fx.t(18)


def answers(batch, day=6, prices=(101, 102, 103, 104)):
    return build_labels(batch, lab.plan(day), [lab.quote(s, p, day) for s, p in zip(fx.IDS, prices)],
                        as_of=fx.t(day+3))


def period(day, *, late=False, single=False):
    b = fx.batch(day)
    quotes = [lab.quote(sid, 100+i, day) for i, sid in enumerate(fx.IDS, 1)]
    if late:
        quotes[0]["available_at"] = fx.t(10, "17:00:00")
    labels = build_labels(b, lab.plan(day), quotes[:1] if single else quotes, as_of=fx.t(16))
    return ev.evaluate_period(b, labels, rules=RULES)


def split(p, **changes):
    return dict(dict(version="split-1", source_ref="fixture/frozen", train_start=fx.t(3),
                     frozen_at=fx.t(2), fit_at=fx.t(9), test_start=fx.t(10, "14:30:00"),
                     test_end=fx.t(17), recipe=p["recipe"], untouched=True, log_complete=True,
                     trial_ids=["alternate", "failed", "final"], test_trial_id="final", test_signals=[fx.t(13)],
                     access_evidence_ref="fixture/access"), **changes)


def attempts():
    return [dict(trial_id="alternate", sample="validation", at=fx.t(8), tuned=True,
                 source_ref="a", value="0.4"),
            dict(trial_id="failed", sample="training", at=fx.t(9), tuned=False,
                 source_ref="b", failure="missing series"),
            dict(trial_id="final", sample="test", at=fx.t(16), tuned=False, source_ref="c")]


def proof(b, check, status="pass", at=fx.t(12), **more):
    return fx.record(check, dict(batch_digest=b["sha256"], status=status, reason="synthetic", **more),
                     at=at)


class Evaluation(unittest.TestCase):
    def test_F03_05_ok(self):
        b = fx.batch()
        p = ev.evaluate_period(b, answers(b), rules=RULES)
        self.assertEqual(p["coverage"], dict(eligible=4, scored=4, paired=4, label_coverage=1))
        self.assertEqual(p["groups"][0]["members"], ["A", "B"])
        self.assertEqual(p["groups"][1]["sector_weights"], {"second": 1})
        self.assertIsNone(p["membership_change"])
        self.assertEqual(Decimal(p["gross_spread"]), Decimal("0.02"))
        self.assertIn("gross_only", p["limits"])
        nxt = fx.batch(7, last=[104, 101, 102, 103])
        after = ev.evaluate_period(nxt, answers(nxt, 7), rules=RULES, previous=p)
        self.assertEqual(after["membership_change"], 0.5)
        self.assertEqual(after["groups"][1]["members"], ["D", "A"])

    def test_F03_05_error(self):
        flat, b = fx.batch(last=[100]*4), fx.batch()
        for source, labels, expected in ((flat, answers(flat), "constant_input"),
                (b, answers(b, prices=[100]*4), "constant_input"),
                (b, answers(b, prices=[100, 101]), "insufficient_coverage")):
            p = ev.evaluate_period(source, labels, rules=RULES)
            self.assertEqual(p["ic_status"], expected)
            self.assertIsNone(p["ic"])
            self.assertIsNone(p["rank_ic"])
            self.assertIsNone(p["gross_spread"])

    def test_F03_05_acceptance(self):
        b = fx.batch()
        p = ev.evaluate_period(b, answers(b, prices=[104, 103, 102, 101]), rules=RULES)
        self.assertEqual((p["ic"], p["rank_ic"]), (-1.0, -1.0))
        self.assertEqual(Decimal(p["gross_spread"]), Decimal("-0.02"))
        self.assertEqual(p["net_value"], "unverified")
        shuffled = ev.evaluate_period(b, answers(b, prices=[101, 103, 102, 110]), rules=RULES)
        self.assertAlmostEqual(shuffled["rank_ic"], 0.8)
        self.assertNotEqual(shuffled["ic"], shuffled["rank_ic"])

    def test_group_assignment_precedes_join_and_ties_are_disclosed(self):
        b = fx.batch(last=(101, 102, 102, 103))
        result = ev.evaluate_period(b, answers(b, prices=[101, 102, 103]), rules=RULES)
        self.assertEqual(result["groups"][1]["members"], ["C", "D"])
        self.assertEqual(result["groups"][1]["labeled_count"], 1)
        self.assertEqual(result["spread_status"], "tie_split")
        self.assertIsNone(result["gross_spread"])
        self.assertAlmostEqual(result["rank_ic"], 3**0.5/2)
        unscored = fx.batch(last=[101, 102, 103])
        p = ev.evaluate_period(unscored, answers(unscored), rules=RULES)
        self.assertEqual(Decimal(p["eligible_baseline"]), Decimal("0.025"))
        self.assertEqual(Decimal(p["paired_baseline"]), Decimal("0.02"))

    def test_price_and_accounting_use_same_label_and_evaluation_interfaces(self):
        results = []
        for batch in (fx.batch(), fx.other()):
            labels = answers(batch)
            evaluation = ev.evaluate_period(batch, labels, rules=RULES)
            results.append((evaluation["rank_ic"], evaluation["recipe"]))
        self.assertEqual([r[0] for r in results], [1, 1])
        self.assertNotEqual(results[0][1], results[1][1])

    def test_F03_06_ok(self):
        p, q = period(6), period(13)
        result = ev.review_holdout([p, q], split(p), attempts(), as_of=NOW)
        self.assertEqual(result["status"], "held_out")
        self.assertEqual(result["sensitivity"], {"alternate": "0.4"})
        self.assertEqual(result["attempts"][1]["failure"], "missing series")
        self.assertEqual(Decimal(result["training_fit"]["mean"]), Decimal("2.5"))
        self.assertEqual(result["test_summary"]["observed_range"], ["1.0", "1.0"])
        self.assertFalse(result["requires_new_test"])

    def test_F03_06_error(self):
        p, q = period(6), period(13)
        log = attempts()
        log.append(dict(log[-1], trial_id="after_look", tuned=True))
        result = ev.review_holdout([p, q], split(p), log, as_of=NOW)
        self.assertEqual(result["status"], "exploratory")
        self.assertTrue(result["requires_new_test"])
        self.assertIn("test_used_for_tuning", result["limits"])
        self.assertIn("repeated_or_missing_test", result["limits"])
        self.assertIn("unplanned_trial", result["limits"])

    def test_F03_06_acceptance(self):
        periods = [period(d, late=d == 7, single=True) for d in (8, 9, 7, 6)] + [period(13)]
        result = ev.review_holdout(periods, split(periods[0]), attempts(), as_of=NOW)
        self.assertEqual([r["batch_id"] for r in result["training"]], ["b-6"])
        self.assertEqual({r["batch_id"]: r["reason"] for r in result["excluded"]},
                         {"b-8": "overlap", "b-9": "overlap", "b-7": "label_not_known_at_fit"})
        self.assertEqual(Decimal(result["training_fit"]["mean"]), 1)
        log = attempts()
        log[-1]["tuned"] = True
        self.assertEqual(ev.review_holdout(periods, split(periods[0]), log, as_of=NOW)["status"], "exploratory")

    def test_F03_07_ok(self):
        b = fx.batch()
        review = ev.review_handoff(b, as_of=NOW, evidence=[
            proof(b, "calculation", scored_ids=list(fx.IDS), independent_ref="recompute")])
        self.assertEqual(review["coverage"]["scored"], 4)
        self.assertEqual(review["checks"]["calculation"]["status"], "pass")
        self.assertEqual(review["checks"]["receipt"]["status"], "unverified")
        self.assertEqual(review["disposition"], "not_established")
        self.assertEqual(review["batch_digest"], b["sha256"])

    def test_F03_07_error(self):
        b = fx.batch()
        out = ev.review_handoff(b, as_of=NOW, evidence=[
            proof(b, "receipt", consumer_ref="consumer-A"), proof(b, "incremental", "fail")])
        self.assertEqual(out["checks"]["receipt"]["status"], "pass")
        self.assertEqual(out["checks"]["incremental"]["status"], "fail")
        self.assertEqual(out["disposition"], "not_established")
        self.assertEqual(out["checks"]["adoption"]["status"], "unverified")

    def test_F03_07_acceptance(self):
        b = fx.batch(13)
        labels = answers(b, 13, prices=(101, 102, 103))
        q = ev.evaluate_period(b, labels, rules=RULES)
        holdout = ev.review_holdout([period(6), q], split(q), attempts(), as_of=NOW)
        evidence = [proof(b, "calculation", at=NOW, independent_ref="independent", scored_ids=list(fx.IDS)),
                    proof(b, "incremental", at=NOW, baseline_ref="baseline", holdout_digest=holdout["sha256"]),
                    proof(b, "net_value", "fail", at=NOW), proof(b, "receipt", at=NOW, consumer_ref="consumer-B")]
        out = ev.review_handoff(b, as_of=NOW, labels=labels, holdout=holdout, evidence=evidence)
        self.assertEqual(out["label_gaps"], {"D": "missing_valuation"})
        self.assertEqual({k: r["status"] for k, r in out["checks"].items()},
                         dict(calculation="pass", incremental="pass", net_value="fail",
                              receipt="pass", adoption="unverified"))
        self.assertEqual(out["disposition"], "not_established")
        rows = read_scores(b, at=fx.t(13), expected_sha256=out["batch_digest"])
        self.assertEqual(rows[-1]["score"], "4.000000")
        self.assertEqual(set(rows[-1]), {"instrument_id", "score", "symbol", "missing_reason", "signal_available_at"})
        with self.assertRaisesRegex(ValueError, "out-of-sample"):
            ev.review_handoff(b, as_of=NOW, labels=answers(b, 13), holdout=holdout, evidence=evidence)

    def test_failed_early_or_omitted_test_cannot_certify_holdout(self):
        p, q = period(6), period(13)
        for change, issue in ((dict(failure="failed"), "unexpected_or_failed_test"),
                              (dict(at=fx.t(14)), "test_view_before_evidence")):
            log = attempts()
            log[-1].update(change)
            audited = ev.review_holdout([p, q], split(p), log, as_of=NOW)
            self.assertIn(issue, audited["limits"])
            self.assertEqual(audited["status"], "exploratory")
        incomplete = split(p, test_signals=[fx.t(13), fx.t(14)])
        self.assertIn("missing_test_period", ev.review_holdout([p, q], incomplete, attempts(), as_of=NOW)["limits"])

    def test_test_outcomes_do_not_refit_training(self):
        p, q = period(6), period(13)
        b = fx.batch(13, last=[180, 160, 140, 120])
        perturbed = ev.evaluate_period(b, answers(b, 13), rules=RULES)
        original = ev.review_holdout([p, q], split(p), attempts(), as_of=NOW)
        changed = ev.review_holdout([p, perturbed], split(p), attempts(), as_of=NOW)
        self.assertEqual(original["training_fit"], changed["training_fit"])
        self.assertNotEqual(original["test_summary"], changed["test_summary"])

    def test_pinned_batch_unknown_fields_stale_receipt_and_tampering(self):
        b = fx.batch()
        stale = fx.batch(last=[101, 102, 103, 105])
        with self.assertRaises(ValueError):
            ev.evaluate_period(b, answers(stale), rules=RULES)
        with self.assertRaises(ValueError):
            read_scores(b, at=fx.T, expected_sha256=stale["sha256"])
        with self.assertRaises(ValueError):
            read_scores(b, at=b["valid_until"], expected_sha256=b["sha256"])
        for invalid in (proof(stale, "receipt", consumer_ref="consumer"),
                        proof(b, "calculation", scored_ids=["A"], independent_ref="test"),
                        proof(b, "adoption"), proof(b, "net_value"), proof(b, "incremental")):
            with self.assertRaises(ValueError):
                ev.review_handoff(b, as_of=NOW, evidence=[invalid])
        broken = deepcopy(b)
        broken["rows"][0]["forward_return"] = "0.5"
        with self.assertRaisesRegex(ValueError, "digest"):
            ev.review_handoff(broken, as_of=NOW)
        broken["sha256"] = ev.digest({k: v for k, v in broken.items() if k != "sha256"})
        with self.assertRaises(ValueError):
            read_scores(broken, at=fx.T, expected_sha256=broken["sha256"])

    def test_late_review_duplicate_split_and_unsupported_rule(self):
        b = fx.batch()
        receipt = proof(b, "receipt", consumer_ref="verified")
        out = ev.review_handoff(b, as_of=fx.LATE, evidence=[receipt])
        self.assertEqual(out["checks"]["receipt"]["status"], "unverified")
        with self.assertRaises(ValueError):
            ev.review_handoff(b, as_of=NOW, evidence=[receipt, receipt])
        with self.assertRaises(ValueError):
            ev.evaluate_period(b, answers(b), rules=dict(RULES, min_pairs=True))
        p = period(6)
        with self.assertRaises(ValueError):
            ev.review_holdout([p, p], split(p), attempts(), as_of=NOW)
        with self.assertRaises(ValueError):
            ev.review_holdout([p], split(p, fit_at=fx.t(12)), attempts(), as_of=NOW)
        unknown = ev.review_holdout([p, period(13)], split(p, untouched=None), attempts(), as_of=NOW)
        self.assertEqual(unknown["status"], "exploratory")
