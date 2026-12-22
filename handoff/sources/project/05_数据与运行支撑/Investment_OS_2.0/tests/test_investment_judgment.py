"""Synthetic observations for a historical decision, with independent document IDs."""
from copy import deepcopy
from hashlib import sha256
import json
import sqlite3
import unittest

from domains.investment import judgment as j


def at(t):
    return "2026-03-06T" + t + ":00-05:00"


START, FORMED, VISIBLE, LATER, EXIT, END = map(at, ["09:00","09:20","09:35","09:40","10:00","15:00"])


def pin(x):
    return sha256(json.dumps(x, ensure_ascii=False, sort_keys=True, separators=(",", ":")).encode()).hexdigest()


def example(path="value"):
    scope = dict(account_id="demo-account", strategy_id="alpha", path=path, policy_version=pin("policy"))
    policy = dict(scope, status="effective", currency="USD", confirmation_ref="fixture-only",
                  portfolio_id="pf", mode="actual_planning", first_visible_at=START,
                  effective_at=START, valid_until=END)
    sources = {k:dict(id=k, instrument_id="S", locator="page 5/table 2/" + k, period="2025Q4", scope="group", field=k, source_version="doc1", kind="fact",
                      excerpt="Change: " + v, available_at=START, amount=v, currency="USD", unit="dollar",
                      verified=True) for k,v in (("profit","120.00"), ("gain","30.00"))}
    def ref(k):
        return dict(id=k, sha256=pin(sources[k]), amount=sources[k]["amount"], currency="USD", unit="dollar")
    claim = dict(statement="recurring profit grew", instrument_id="S", support=[ref("profit")],
                 against=[ref("gain")], alternatives=["one-time gain"], invalidation_rule="revision or expiry",
                 profit_bridge=dict(reported="profit",one_off="gain"))
    plan = dict(id="H", version="1", statement="test improvement", measure="USD change", target="positive",
                data_ref="source", falsifier="negative", reviewer="reviewer", start=START, end=EXIT, review_at=END)
    req = dict(scope, judgment_id="j", instrument_id="S", rule_version="r", reason="reviewed", claim=claim,
               hypothesis=plan, decision_at=FORMED, valid_until=END)
    terms = dict(scope, portfolio_id="pf", mode="actual_planning", risk_snapshot=pin("risk"), instrument_id="S", rule_version="r", currency="USD", basis="raw", source_ref="quote1",
                 valuation_ref="calc1", available_at=START, valid_until=END, quote="10.20", valuation_cap="10.80",
                 risk_cap="10.50", risk_allowed=True, invalidated=False, trigger_met=True)
    return req, sources, policy, terms


class DecisionTests(unittest.TestCase):
    def setUp(self):
        self.db=sqlite3.connect(":memory:")
        self.addCleanup(self.db.close)
        self.db.execute("BEGIN IMMEDIATE")
        j.install(self.db)
        self.req, self.docs, self.policy, self.terms = example()
        self.ctx = dict(resolve=self.docs.get, policy=self.policy, terms=self.terms)

    def review(self, **changes):
        return j.review(self.req, **(self.ctx | changes))

    def publish(self, **changes):
        args = dict(self.ctx, version=1, published_at=VISIBLE, received_at=VISIBLE, effective_at=FORMED)
        return j.publish(self.db, self.req, **(args | changes))

    def receive(self, when=LATER, **changes):
        return j.handoff(self.db, "j", at=when, resolve=self.docs.get, policy=self.policy, **changes)

    def test_S02_13_ok(self):
        report = self.review()["review"]
        self.assertEqual((report["support"],report["against"],report["recurring_change"]),(["profit"],["gain"],"90.00"))
        self.assertEqual(len(report["facts"]),2)
        self.assertEqual(report["alternatives"],["one-time gain"])

    def test_S02_13_error(self):
        self.req["claim"]["against"].clear()
        self.assertIn("one_sided:against",self.review()["gaps"])
        self.assertEqual(self.review()["counter_evidence"],[])

    def test_S02_13_acceptance(self):
        self.docs["gain"]["amount"]="120.00"
        self.docs["gain"]["excerpt"]="Change: 120.00"
        self.req["claim"]["against"][0].update(sha256=pin(self.docs["gain"]),amount="120.00")
        card=self.review()
        self.assertEqual(card["review"]["recurring_change"],"0.00")
        self.assertIn("no_recurring_growth",card["gaps"])
        self.assertEqual(card["decision"],"insufficient_evidence")

    def test_S02_14_ok(self):
        self.assertEqual(self.review()["hypothesis"]["plan_sha256"],pin(self.req["hypothesis"]))
        self.assertEqual(j.study(self.req["hypothesis"],at=EXIT)["status"],"due")

    def test_S02_14_error(self):
        self.req["hypothesis"].pop("end")
        self.assertEqual(self.review()["hypothesis"],dict(status="untestable",missing=["end"]))

    def test_S02_14_acceptance(self):
        req, docs, policy, terms=example("short_term")
        self.assertEqual(j.review(req,resolve=docs.get,policy=policy,terms=terms)["decision"],"watch")
        del req["hypothesis"]["measure"]
        self.assertEqual(j.study(req["hypothesis"],at=FORMED)["status"],"untestable")

    def test_S02_15_ok(self):
        initial=self.publish()
        self.assertEqual(initial,self.publish())
        self.assertIsNone(j.current(self.db,"j",at=at("09:30")))
        self.assertEqual(j.current(self.db,"j",at=VISIBLE)["state"],"candidate")
        self.assertEqual(self.receive()["sha256"],pin(initial))
        self.assertEqual(self.receive()["card"]["reason"],"reviewed")

    def test_S02_15_error(self):
        self.req["claim"]["support"][0]["amount"]="121.00"
        self.assertIn("number:profit",self.review()["gaps"])
        self.assertEqual(self.review()["decision"],"insufficient_evidence")

    def test_S02_15_acceptance(self):
        self.publish()
        del self.docs["profit"]
        self.assertEqual(self.review()["decision"],"insufficient_evidence")
        self.assertEqual(self.receive()["reason"],"evidence_missing")
        self.assertIn("evidence:profit",self.review()["gaps"])

    def test_S02_16_ok(self):
        self.publish()
        result=j.monitor(self.db,"j",at=LATER,online=True,triggers=["revision"])
        self.assertEqual(result["status"],"reassess")
        self.assertEqual(result,j.monitor(self.db,"j",at=LATER,online=True,triggers=["revision"]))

    def test_S02_16_error(self):
        self.publish()
        good=j.monitor(self.db,"j",at=LATER,online=True,triggers=[])
        lost=j.monitor(self.db,"j",at=EXIT,online=False,triggers=[])
        self.assertEqual((lost["status"],lost["last_success"],lost["instrument_id"]),("interrupted",good["at"],"S"))
        self.assertEqual(self.receive()["card"]["reason"],"reviewed")

    def test_S02_16_acceptance(self):
        req,docs,policy,terms=example("short_term")
        j.publish(self.db,req,resolve=docs.get,policy=policy,terms=terms,version=1,published_at=VISIBLE,
                  received_at=VISIBLE,effective_at=FORMED)
        self.assertEqual(j.monitor(self.db,"j",at=LATER,online=True,triggers=[])["status"],"watch")
        result=j.monitor(self.db,"j",at=END,online=True,triggers=[])
        self.assertEqual((result["status"],result["reason"]),("expired","reviewed"))

    def trend(self, **options):
        days=["2026-03-04","2026-03-05"]
        rows=[dict(session=d,instrument_id="S",close=c,basis="split",verified=True,currency="USD",
                   observed_at=d+"T21:00:00Z",available_at=d+"T21:10:00Z",source_ref=d,suspended=False) for d,c in zip(days,["9.30","10.20"])]
        rows[-1].update(options)
        return rows, dict(instrument="S",sessions=days, closes={d:d+"T21:00:00Z" for d in days},at=LATER,rule_version="change-v1")

    def test_S02_17_ok(self):
        rows,kw=self.trend()
        result=j.trend(rows,**kw)
        self.assertEqual((result["change"],result["limitations"]),("0.90",[]))
        self.assertEqual(result["snapshot"],pin({x["session"]:x for x in rows}))

    def test_S02_17_error(self):
        for opt in (dict(basis="unknown"),dict(suspended=True),dict(verified=False)):
            rows,kw=self.trend(**opt)
            self.assertIsNone(j.trend(rows,**kw)["change"])
        self.assertIn("missing:2026-03-05",j.trend(rows[:1],**kw)["limitations"])

    def test_S02_17_acceptance(self):
        rows,kw=self.trend()
        initial=j.trend(rows,**kw)
        self.assertEqual(j.trend(rows+[dict(rows[-1],close="77.00",available_at=EXIT)],**kw),initial)

    def test_DEC_01_ok(self):
        self.assertEqual(self.review()["decision"],"candidate")
        for opt, expected in ((dict(quote="10.51"),"watch"),(dict(invalidated=True),"abandon"),
                              (dict(basis="adjusted"),"insufficient_evidence")):
            self.assertEqual(self.review(terms=self.terms|opt)["decision"],expected)

    def test_DEC_01_error(self):
        self.req["model_opinion"]="certain"
        for missing in (dict(policy=None),dict(terms=None),dict(resolve=lambda _:None)):
            result=self.review(**missing)
            self.assertEqual(result["decision"],"insufficient_evidence")
            self.assertTrue(result["gaps"])

    def test_DEC_01_acceptance(self):
        old=self.publish()
        receipt=self.receive()
        self.assertEqual((receipt["receiver"], receipt["card"]["buy_price_cap"]),("02","10.50"))
        self.assertNotIn("target",receipt)
        self.assertFalse(receipt["execution_eligible"])
        self.assertEqual(self.receive(combined=True)["reason"],"score_missing")
        replacement=j.withdraw(self.db,"j",previous_version=1,reason="retraction",published_at=EXIT,
                               received_at=EXIT,effective_at=EXIT)
        self.assertEqual(replacement["supersedes"]["prior_digest"],pin(old))
        self.assertEqual(self.receive(EXIT)["reason"],"withdrawn")
        self.assertTrue(self.receive(LATER)["eligible"])
        links=[dict(judgment_id="j",id=k,version=1,type=k) for k in ("target","pending","filled")]
        self.assertEqual(j.impact(self.db,"j",at=LATER,links=links),[])
        self.assertEqual([x["action"] for x in j.impact(self.db,"j",at=EXIT,links=links)],
                         ["invalidate","check_cancellation","retain_and_reassess"])

    def test_late_receipt_and_impossible_publication(self):
        with self.assertRaisesRegex(ValueError,"clocks"):
            self.publish(published_at=START)
        self.publish(received_at=EXIT)
        self.assertFalse(self.receive()["eligible"])
        self.assertTrue(self.receive(EXIT)["eligible"])

    def test_quote_and_policy_expiry_and_identity_conflict(self):
        self.assertIn("effective_policy",self.review(policy=dict(self.policy,account_id="other"))["gaps"])
        self.assertIn("valuation_or_risk",self.review(terms=dict(self.terms,valid_until=FORMED))["gaps"])
        self.publish()
        with self.assertRaisesRegex(ValueError,"conflict"):
            self.publish(terms=dict(self.terms,risk_cap="11.00"))
        self.policy["status"]="withdrawn"
        self.assertFalse(self.receive()["eligible"])

    def test_combined_use_needs_matching_score_receipt(self):
        self.publish()
        self.assertFalse(self.receive(combined=True,score_ref="invented")["eligible"])
        record=dict(ref="s",judgment_digest=self.receive()["sha256"],instrument_id="S",strategy_id="alpha",
                    score="0.230000",missing_reason=None,verified=True,signal_available_at=VISIBLE,valid_until=END,source_version="v1")
        for change in (dict(verified=1),dict(signal_available_at=EXIT),dict(instrument_id="X"),
                       dict(judgment_digest="changed"),dict(valid_until=LATER)):
            self.assertFalse(self.receive(combined=True,score_ref="s",verify_score=lambda _:record|change)["eligible"])
        self.assertTrue(self.receive(combined=True,score_ref="s",verify_score=lambda _:record)["eligible"])

    def test_terms_expire_before_handoff(self):
        self.terms["valid_until"]=LATER
        self.publish()
        self.assertTrue(self.receive(VISIBLE)["eligible"])
        self.assertFalse(self.receive(LATER)["eligible"])

    def test_stored_digest_or_version_tampering(self):
        self.publish()
        self.db.execute("UPDATE inv_judgment_log SET version=2")
        with self.assertRaisesRegex(ValueError, "broken judgment"):
            self.receive()

    def test_short_requires_observed_bound_outcome(self):
        req, docs, policy, terms = example("short_term")
        def verdict():
            return j.review(req, resolve=docs.get, policy=policy, terms=terms)["decision"]
        terms["outcome_ref"] = "missing"
        self.assertNotEqual(verdict(), "candidate")
        req["decision_at"] = EXIT
        self.assertNotEqual(verdict(), "candidate")
        docs["missing"] = dict(id="missing", instrument_id="S", plan_sha256=pin(req["hypothesis"]),
                               verified=True, available_at=EXIT, conclusion="supports", source_version="v1")
        self.assertEqual(verdict(), "candidate")
        docs["missing"]["plan_sha256"] = pin("other")
        self.assertNotEqual(verdict(), "candidate")

    def test_disguised_duplicate_counterevidence(self):
        self.req["claim"].pop("profit_bridge")
        self.docs["gain"] = dict(self.docs["profit"], id="gain")
        self.req["claim"]["against"][0].update(amount="120.00",sha256=pin(self.docs["gain"]))
        self.assertIn("duplicate:gain", self.review()["gaps"])

    def test_policy_visibility_and_risk_scope(self):
        self.assertIn("effective_policy", self.review(policy=dict(self.policy,first_visible_at=VISIBLE))["gaps"])
        for change in (dict(mode="trial"), dict(portfolio_id="other"), dict(risk_snapshot="invalid")):
            self.assertIn("valuation_or_risk", self.review(terms=self.terms | change)["gaps"])

    def test_profit_period_and_signed_arithmetic(self):
        from decimal import localcontext
        doc = self.docs["gain"]
        def apply():
            self.req["claim"]["against"][0].update(amount=doc["amount"],sha256=pin(doc))
            return self.review()["review"]["recurring_change"]
        doc["period"] = "2024Q1"
        self.assertIsNone(apply())
        doc.update(period="2025Q4",amount="1.23")
        with localcontext() as ctx:
            ctx.prec = 2
            self.assertEqual(apply(), "118.77")
        doc.update(amount="-30.00")
        self.assertEqual(apply(),"150.00")
        doc.update(amount="0.00")
        self.assertEqual(apply(),"120.00")

    def test_session_close_requires_actual_observation(self):
        rows, kw = self.trend(observed_at="2026-03-05T14:00:00Z")
        self.assertIsNone(j.trend(rows, **kw)["change"])
        rows, kw = self.trend(available_at="2026-03-05T15:00:00Z")
        self.assertIsNone(j.trend(rows, **kw)["change"])

    def test_duplicate_reference_cannot_replace_verified_amount(self):
        claim = self.req["claim"]
        claim["against"].append(dict(claim["support"][0], amount="999.00"))
        report = self.review()["review"]
        self.assertIn("duplicate:profit", report["gaps"])
        self.assertEqual(report["recurring_change"], "90.00")

    def test_incomplete_source_and_policy_report_gaps(self):
        del self.docs["profit"]["available_at"]
        self.req["claim"]["support"][0]["sha256"] = pin(self.docs["profit"])
        self.assertIn("evidence:profit", self.review()["gaps"])
        del self.policy["effective_at"]
        del self.terms["valid_until"]
        self.assertIn("effective_policy", self.review()["gaps"])
        self.assertIn("valuation_or_risk", self.review()["gaps"])

    def test_policy_for_different_instrument(self):
        card = self.review(policy=dict(self.policy, instrument_id="OTHER"))
        self.assertIn("effective_policy", card["gaps"])
        self.assertEqual(card["decision"], "insufficient_evidence")

    def test_decision_waits_for_first_readable_evidence_and_terms(self):
        self.docs["profit"]["first_readable_at"] = VISIBLE
        self.req["claim"]["support"][0]["sha256"] = pin(self.docs["profit"])
        self.terms["processed_at"] = VISIBLE
        card = self.review()
        self.assertIn("evidence:profit", card["gaps"])
        self.assertIn("valuation_or_risk", card["gaps"])
        self.req["decision_at"] = VISIBLE
        self.assertEqual(self.review()["decision"], "candidate")

    def test_trend_ignores_not_yet_readable_close_revision(self):
        rows, kw = self.trend()
        revision = dict(rows[-1], first_readable_at=EXIT, close="77.00")
        self.assertEqual(j.trend(rows + [revision], **kw), j.trend(rows, **kw))
        self.assertIsNone(j.trend([rows[0], revision], **kw)["change"])

    def test_short_outcome_and_joint_score_must_be_readable(self):
        req, docs, policy, terms = example("short_term")
        req["decision_at"] = EXIT
        terms["outcome_ref"] = "observation"
        docs["observation"] = dict(id="observation", instrument_id="S", source_version="v1",
                                   plan_sha256=pin(req["hypothesis"]), verified=True, conclusion="supports",
                                   available_at=EXIT, first_readable_at=at("10:01"))
        self.assertEqual(j.review(req, resolve=docs.get, policy=policy, terms=terms)["decision"], "watch")
        self.publish()
        score = dict(ref="s", instrument_id="S", strategy_id="alpha", source_version="v1",
                     judgment_digest=self.receive()["sha256"], verified=True, score="0.100000",
                     signal_available_at=VISIBLE, first_readable_at=EXIT, valid_until=END)
        args = dict(combined=True, score_ref="s", verify_score=lambda _: score)
        self.assertFalse(self.receive(LATER, **args)["eligible"])
        self.assertTrue(self.receive(EXIT, **args)["eligible"])

    def test_withdrawal_retry_and_stale_republication(self):
        self.publish()
        args = dict(previous_version=1, reason="restated", published_at=EXIT,
                    received_at=at("10:02"), effective_at=EXIT)
        withdrawal = j.withdraw(self.db, "j", **args)
        self.assertEqual(j.withdraw(self.db, "j", **args), withdrawal)
        self.assertTrue(self.receive(EXIT)["eligible"])
        self.assertEqual(self.receive(at("10:02"))["reason"], "withdrawn")
        revision = dict(version=3, published_at=at("10:05"), received_at=at("10:05"),
                        effective_at=at("10:05"))
        with self.assertRaises(ValueError):
            self.publish(**revision)
        self.req["decision_at"] = at("10:04")
        self.publish(**revision)
        self.assertEqual(self.receive(at("10:05"))["version"], 3)
        self.assertEqual(self.receive(LATER)["version"], 1)

    def test_revision_trigger_survives_outage_until_reassessment(self):
        self.publish()
        j.monitor(self.db, "j", at=LATER, online=True, triggers=["restatement"])
        j.monitor(self.db, "j", at=at("09:42"), online=False, triggers=[])
        resumed = j.monitor(self.db, "j", at=at("09:45"), online=True, triggers=[])
        self.assertEqual(resumed["status"], "reassess")
        self.assertFalse(self.receive(at("09:45"))["eligible"])
        self.assertTrue(self.receive(VISIBLE)["eligible"])
        self.req["decision_at"] = at("09:50")
        self.publish(version=2, published_at=EXIT, effective_at=EXIT, received_at=EXIT)
        self.assertTrue(self.receive(EXIT)["eligible"])
        self.assertEqual(j.monitor(self.db, "j", at=EXIT, online=True, triggers=[])["status"], "candidate")

    def test_evidence_revision_downgrade_rollback_and_retry(self):
        self.publish()
        self.docs["gain"]["source_version"] = "doc2"
        self.assertEqual(self.receive()["reason"], "evidence_missing")
        self.req["decision_at"] = LATER
        self.db.execute("SAVEPOINT downgrade")
        args = dict(version=2, published_at=LATER, received_at=EXIT, effective_at=LATER)
        item = self.publish(**args)
        self.assertEqual(item["card"]["decision"], "insufficient_evidence")
        self.db.execute("ROLLBACK TO downgrade")
        self.assertEqual(j.current(self.db, "j", at=EXIT)["version"], 1)
        self.assertEqual(self.publish(**args), item)
        link = dict(judgment_id="j", id="t", type="target", version=1)
        self.assertEqual(j.impact(self.db, "j", at=LATER, links=[link]), [])
        notice, = j.impact(self.db, "j", at=EXIT, links=[link])
        self.assertEqual((notice["action"], notice["superseded_by"]), ("invalidate", item["supersedes"]))

    def test_pre_trigger_decision_cannot_clear_later_review_request(self):
        self.publish()
        old = j.monitor(self.db, "j", at=VISIBLE, online=True, triggers=[])
        j.monitor(self.db, "j", at=LATER, online=True, triggers=["revision"])
        self.assertEqual(j.monitor(self.db, "j", at=VISIBLE, online=True, triggers=[]), old)
        with self.assertRaisesRegex(ValueError, "stale"):
            j.monitor(self.db, "j", at=at("09:37"), online=True, triggers=[])
        self.req["decision_at"] = at("09:38")
        with self.assertRaises(ValueError):
            self.publish(version=2, published_at=EXIT, received_at=EXIT, effective_at=EXIT)
        self.assertEqual(self.receive(EXIT)["reason"], "reassess")

    def test_cannot_withdraw_an_already_withdrawn_version(self):
        self.publish()
        args = dict(reason="invalid", published_at=EXIT, received_at=EXIT, effective_at=EXIT)
        j.withdraw(self.db, "j", previous_version=1, **args)
        with self.assertRaises(ValueError):
            j.withdraw(self.db, "j", previous_version=2, **args)
        self.assertEqual(len(j.history(self.db, "j", at=EXIT)), 2)

    def test_withdrawal_issued_during_delivery_delay(self):
        self.publish(received_at=at("09:45"))
        with self.assertRaises(ValueError):
            j.withdraw(self.db, "j", previous_version=1, reason="impossible", published_at=at("09:30"),
                       effective_at=at("09:30"), received_at=EXIT)
        item = j.withdraw(self.db, "j", previous_version=1, reason="revision", published_at=LATER,
                          effective_at=LATER, received_at=EXIT)
        self.assertEqual(self.receive(LATER)["reason"], "not_visible")
        self.assertTrue(self.receive(at("09:50"))["eligible"])
        self.assertEqual(self.receive(EXIT)["reason"], "withdrawn")
        self.assertEqual(item["supersedes"]["visible_at"], "2026-03-06T15:00:00.000000+00:00")
        self.assertEqual(item["supersedes"]["effective_at"], "2026-03-06T14:40:00.000000+00:00")

    def test_scheduled_judgment_withdrawn_before_activation(self):
        self.publish(effective_at=EXIT)
        j.withdraw(self.db, "j", previous_version=1, reason="revision", published_at=LATER,
                   effective_at=LATER, received_at=LATER)
        self.assertFalse(self.receive(LATER)["eligible"])
        self.assertEqual(self.receive(EXIT)["reason"], "withdrawn")

    def test_future_revision_prepared_before_trigger_requires_reassessment(self):
        self.publish()
        self.req["decision_at"] = at("09:36")
        self.publish(version=2, published_at=at("09:37"), received_at=at("09:38"), effective_at=EXIT)
        j.monitor(self.db, "j", at=LATER, online=True, triggers=["restatement"])
        self.assertFalse(self.receive(EXIT)["eligible"])
        self.assertEqual(j.monitor(self.db, "j", at=EXIT, online=True, triggers=[])["status"], "reassess")

    def test_joint_score_publication_cannot_follow_cutoff(self):
        self.publish()
        score = dict(ref="s", instrument_id="S", strategy_id="alpha", source_version="v1",
                     judgment_digest=self.receive()["sha256"], verified=True, score="0.100000",
                     signal_available_at=VISIBLE, available_at=EXIT, valid_until=END)
        args = dict(combined=True, score_ref="s", verify_score=lambda _: score)
        self.assertFalse(self.receive(LATER, **args)["eligible"])
        self.assertTrue(self.receive(EXIT, **args)["eligible"])

    def test_missing_reference_or_hypothesis_is_reported_for_review(self):
        self.req["claim"]["support"] = [{}]
        self.req["hypothesis"] = None
        card = self.review()
        self.assertEqual(card["decision"], "insufficient_evidence")
        self.assertIn("one_sided:support", card["gaps"])
        self.assertEqual(card["hypothesis"]["status"], "untestable")
        self.assertIn("measure", card["hypothesis"]["missing"])


class ArgumentPlanTests(unittest.TestCase):
    def setUp(self):
        self.f = DecisionTests()
        self.f.setUp()
        self.addCleanup(self.f.doCleanups)

    def test_study_is_bound_to_both_sides(self):
        f = self.f
        card = f.review()
        study = card["hypothesis"]
        self.assertEqual(study["evidence_sha256"], pin(card["review"]))
        self.assertEqual(study["evidence_gaps"], [])
        self.assertEqual(study["plan_sha256"], pin(f.req["hypothesis"]))
        self.assertEqual(f.publish()["card"]["hypothesis"], study)

    def test_missing_counterevidence_preserves_schedule_only(self):
        f = self.f
        original = f.review()["hypothesis"]
        f.req["claim"]["against"].clear()
        revised = f.publish()["card"]
        plan = revised["hypothesis"]
        self.assertEqual(plan["plan_sha256"], original["plan_sha256"])
        self.assertNotEqual(plan["evidence_sha256"], original["evidence_sha256"])
        self.assertEqual(plan["status"], "observe")
        self.assertIn("one_sided:against", plan["evidence_gaps"])
        self.assertEqual(revised["decision"], "insufficient_evidence")
        self.assertFalse(f.receive(LATER)["eligible"])

    def test_revised_fact_rebinds_without_rewriting_first_plan(self):
        f = self.f
        first = f.publish()
        f.docs["gain"].update(amount="120.00", excerpt="Change: 120.00")
        f.req["claim"]["against"][0].update(sha256=pin(f.docs["gain"]), amount="120.00")
        f.req["decision_at"] = LATER
        second = f.publish(version=2, published_at=LATER, received_at=LATER, effective_at=LATER)
        prior, current = (c["card"]["hypothesis"] for c in (first, second))
        self.assertIn("no_recurring_growth", current["evidence_gaps"])
        self.assertNotEqual(prior["evidence_sha256"], current["evidence_sha256"])
        self.assertEqual(j.current(f.db, "j", at=VISIBLE)["card"]["hypothesis"], prior)
        self.assertEqual(current["plan_sha256"], prior["plan_sha256"])
        self.assertFalse(f.receive(LATER)["eligible"])

    def test_disagreement_between_plan_and_review_refuses_handoff(self):
        f = self.f
        item = f.publish()
        item["card"]["hypothesis"]["evidence_sha256"] = "0" * 64
        f.db.execute("UPDATE inv_judgment_log SET body=?,sha=? WHERE id='j'", (json.dumps(item), pin(item)))
        self.assertEqual(f.receive(LATER), {"eligible": False, "reason": "hypothesis_changed"})

    def test_changed_original_review_is_not_the_bound_study(self):
        f = self.f
        item = f.publish()
        item["card"]["review"]["recurring_change"] = "120.00"
        f.db.execute("UPDATE inv_judgment_log SET body=?,sha=? WHERE id='j'", (json.dumps(item), pin(item)))
        self.assertEqual(f.receive(LATER), {"eligible": False, "reason": "hypothesis_changed"})

    def test_existing_study_digest_cannot_cover_a_different_measure(self):
        f = self.f
        item = f.publish()
        item["card"]["hypothesis"]["plan"]["measure"] = "volume"
        f.db.execute("UPDATE inv_judgment_log SET body=?,sha=? WHERE id='j'", (json.dumps(item), pin(item)))
        self.assertEqual(f.receive(LATER), {"eligible": False, "reason": "hypothesis_changed"})
