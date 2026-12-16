"""In-memory, fixed research examples only. No live issuers or document reads."""

from dataclasses import replace
from hashlib import sha256
import json
import sqlite3
import unittest

from domains.investment import intake


MON = "2025-01-06T09:00:00-05:00"
OPEN = "2025-01-06T09:30:00-05:00"
CLOSE = "2025-01-06T16:00:00-05:00"
TUE = "2025-01-07T09:00:00-05:00"
LATER = "2025-01-07T16:00:00-05:00"
PAGE = "非公开段落\n净利润 120.00 USD\n附注不在引用范围"
UPDATED = PAGE.replace("120.00", "102.00")


def source(receipt="a", text=PAGE, **changes):
    """A host receipt pinned independently of the original supplied to freeze."""
    base = intake.Source(
        receipt_id=receipt, license_id="internal-01", source_id="filings",
        announcement_id="issuer-17", document_id="report-17", revision_id="r1",
        security_id="sec-01", event_type="earnings", title="季度利润公告",
        address="https://example.invalid/report", published_at=MON, available_at=MON,
        received_at=MON, processed_at=OPEN, source_sha256=sha256(text.encode()).hexdigest(),
        retention="full", page=2, location="表1 / 净利润", start=text.index("\n") + 1,
        excerpt_sha256=sha256(text.splitlines()[1].encode()).hexdigest(),
        end=text.rindex("\n"), priority="high")
    return replace(base, **changes)


def correction(**changes):
    return replace(source("b", UPDATED, revision_id="r2", relation="revision",
                          previous_revision="r1", published_at=TUE, available_at=TUE,
                          received_at=TUE, processed_at=TUE, changed_fields=("profit",)), **changes)


def build_intake(db, receipts):
    intake.install(db)
    return intake.Intake(db, resolve=receipts.get,
                         identify=lambda symbol, at: {"EX": "sec-01", "XY": "sec-02"}.get(symbol))


class IntakeTests(unittest.TestCase):
    def setUp(self):
        self.db = sqlite3.connect(":memory:")
        self.addCleanup(self.db.close)
        self.receipts = {"a": source(), "b": correction()}
        self.store = build_intake(self.db, self.receipts)

    def task(self, request_id="task", **changes):
        args = dict(question="最近利润变强", subject="EX", path="value", as_of=CLOSE)
        return self.store.submit(request_id, **{**args, **changes})

    def freeze(self, grant, original=PAGE):
        self.receipts[grant.receipt_id] = grant
        return self.store.freeze(grant.receipt_id, original)

    def test_S02_01_ok(self):
        task = self.task(origin="system", path="short_term", priority="high", missing=["审计报告"])
        self.assertEqual(task["scope"], {"security_id": "sec-01", "subject": "EX",
                                         "path": "short_term", "as_of": "2025-01-06T21:00:00.000000+00:00"})
        self.assertEqual(task["priority"], "high")
        self.assertIn("审计报告", task["gaps"])
        self.assertEqual(task, self.store.task(task["research_id"]))
        self.assertNotEqual(task["research_id"], self.task("other")["research_id"])

    def test_S02_01_error(self):
        task = self.task(question="全面分析一下公司以及行业趋势", subject="unresolved")
        self.assertGreaterEqual(len(task["questions"]), 3)
        self.assertIn("行业趋势", "".join(task["questions"]))
        self.assertEqual(task["status"], "pending_identity")
        self.assertIn("证券身份", self.store.task(task["research_id"])["gaps"])
        with self.assertRaises(ValueError):
            self.store.cite(task["research_id"], self.store.freeze("a", PAGE)["evidence_id"],
                            linked_at=CLOSE)

    def test_S02_01_acceptance(self):
        task = self.task()
        self.assertEqual(task["status"], "research")
        for need in ("财报", "报告期", "反证"):
            self.assertIn(need, task["gaps"])
            self.assertIn(need, "".join(task["questions"]))
        self.assertEqual(task["question"], "最近利润变强")
        self.assertFalse(task.keys() & {"decision", "amount", "score", "order"})
        self.assertEqual(self.task("anonymous", subject=None)["status"], "pending_identity")
        self.assertEqual(task, self.task())
        self.assertEqual(self.db.execute("SELECT COUNT(*) FROM inv_intake_tasks").fetchone()[0], 2)

    def test_S02_02_ok(self):
        first = self.store.freeze("a", PAGE)
        second = self.freeze(source("mirror", source_id="news", announcement_id="feed-5"))
        self.assertTrue(first["triggered"])
        self.assertEqual((first["reason"], first["priority"]), ("new_event", "high"))
        self.assertEqual(second["event_id"], first["event_id"])
        self.assertNotEqual(second["evidence_id"], first["evidence_id"])
        self.assertEqual({s["announcement_id"] for s in second["sources"]}, {"issuer-17", "feed-5"})
        self.assertFalse(second["triggered"])
        self.assertFalse(self.store.freeze("a", PAGE)["inserted"])

    def test_S02_02_error(self):
        a = self.freeze(source(document_id=None))
        b = self.freeze(source("other", UPDATED, source_id="news", document_id=None,
                               title="季度利润公告（简讯）"), UPDATED)
        self.assertNotEqual(a["event_id"], b["event_id"])
        self.assertEqual(b["related"], [a["event_id"]])
        self.assertEqual(len(self.store.verified_events(CLOSE)), 2)

    def test_S02_02_acceptance(self):
        original = self.store.freeze("a", PAGE)
        mirror = self.freeze(source("copy", source_id="second"))
        self.assertEqual([original["triggered"], mirror["triggered"]], [True, False])
        link = self.store.cite(self.task()["research_id"], original["evidence_id"],
                               linked_at=CLOSE, fields=["profit"], card_id="card-v1")
        before = self.store.verified_events(CLOSE)
        revised = self.store.freeze("b", UPDATED)
        self.assertTrue(revised["triggered"])
        self.assertEqual(revised["affected_cards"], ["card-v1"])
        self.assertEqual(revised["changed_fields"], ["profit"])
        self.assertEqual(revised["reason"], "revision")
        self.assertEqual(self.store.verified_events(CLOSE), before)
        self.assertEqual(self.store.evidence(link["evidence_id"])["quote"], "净利润 120.00 USD")
        other = self.freeze(source("other", announcement_id="issuer-18", document_id="different"))
        self.assertTrue(other["triggered"])
        self.assertEqual(len(self.store.verified_events(LATER)), 2)

    def test_S02_03_ok(self):
        identifier = self.store.freeze("a", PAGE)["evidence_id"]
        record = self.store.evidence(identifier)
        self.assertEqual(record["source"]["page"], 2)
        self.assertEqual(record["source"]["location"], "表1 / 净利润")
        self.assertEqual(record["source"]["source_sha256"], sha256(PAGE.encode()).hexdigest())
        self.assertEqual(record["quote"], "净利润 120.00 USD")
        with self.assertRaises(ValueError):
            self.store.freeze("a", UPDATED)
        record["source"]["location"] = "overwritten"
        self.assertEqual(self.store.evidence(identifier)["source"]["location"], "表1 / 净利润")

    def test_S02_03_error(self):
        missing = self.freeze(source(retention="excerpt"), None)
        self.assertEqual(self.store.evidence(missing["evidence_id"])["status"], "missing_original")
        self.assertEqual(self.store.verified_events(CLOSE), [])
        self.assertFalse(missing["triggered"])
        good = self.store.freeze("a", PAGE)
        self.assertEqual(self.store.evidence(good["evidence_id"])["quote"], "净利润 120.00 USD")
        self.assertNotIn("非公开段落", "".join(self.db.iterdump()))
        self.assertNotIn("附注不在引用范围", "".join(self.db.iterdump()))
        self.assertEqual(good["missing_ids"], [missing["evidence_id"]])

    def test_S02_03_acceptance(self):
        old = self.store.freeze("a", PAGE)
        new = self.store.freeze("b", UPDATED)
        self.assertEqual(self.store.evidence(old["evidence_id"])["content"], PAGE)
        self.assertEqual(self.store.evidence(new["evidence_id"])["content"], UPDATED)
        self.assertEqual(self.store.evidence(old["evidence_id"])["source"]["revision_id"], "r1")

    def test_S02_04_ok(self):
        original = self.store.freeze("a", PAGE)
        profit, sales = self.task(), self.task("sales", question="最近收入变化")
        for task, metric in ((profit, "profit"), (sales, "sales")):
            self.store.cite(task["research_id"], original["evidence_id"], linked_at=CLOSE,
                            fields=[metric], card_id=metric + "-card")
        self.store.freeze("b", UPDATED)
        event, = self.store.verified_events(LATER)
        self.assertEqual(event["previous_revision"], "r1")
        self.assertEqual(event["affected_research"], [profit["research_id"]])
        self.assertEqual(event["affected_cards"], ["profit-card"])
        self.assertEqual(self.store.evidence(event["evidence_id"])["quote"], "净利润 102.00 USD")
        self.assertEqual([e["current"] for e in self.store.history(LATER)], [False, True])

    def test_S02_04_error(self):
        self.store.freeze("a", PAGE)
        self.freeze(correction(relation="unknown", previous_revision=None), UPDATED)
        versions = self.store.history(LATER)
        self.assertEqual([e["revision_id"] for e in versions], ["r1", "r2"])
        self.assertEqual([e["status"] for e in versions], ["conflict", "conflict"])
        self.assertEqual(self.store.verified_events(LATER), [])
        self.assertEqual(len(self.store.verified_events(CLOSE)), 1)

    def test_S02_04_acceptance(self):
        self.store.freeze("b", UPDATED)
        self.store.freeze("a", PAGE)
        self.assertEqual([e["revision_id"] for e in self.store.history(CLOSE)], ["r1"])
        self.assertEqual(self.store.verified_events("2025-01-07T13:59:59.999999Z")[0]["revision_id"], "r1")
        self.assertEqual(self.store.verified_events("2025-01-07T14:00:00Z")[0]["revision_id"], "r2")
        self.assertEqual(self.store.verified_events(LATER, known_as_of=CLOSE)[0]["revision_id"], "r1")

    def test_reference_only(self):
        event = self.freeze(source(retention="reference"))
        ref = self.store.evidence(event["evidence_id"])
        self.assertIsNone(ref["quote"])
        self.assertIsNone(ref["content"])
        self.assertNotIn("120.00", "".join(self.db.iterdump()))
        self.assertEqual(ref["source"]["start"], PAGE.index("净利润"))
        self.assertEqual(ref["source"]["end"], PAGE.rindex("\n"))

    def test_delayed_read_does_not_backdate(self):
        self.freeze(source(received_at=TUE, processed_at=LATER))
        historical, = self.store.history(CLOSE)
        self.assertEqual(historical["mode"], "research")
        self.assertEqual(self.store.verified_events(CLOSE, known_as_of=LATER), [])
        self.assertEqual(self.store.verified_events(TUE), [])
        self.assertEqual(self.store.verified_events(LATER)[0]["revision_id"], "r1")
        with self.assertRaises(ValueError):
            self.store.cite(self.task()["research_id"], historical["evidence_id"], linked_at=LATER)

    def test_untrusted_receipt_and_revocation(self):
        for invalid in (None, True, {"approved": True}, source("different"),
                        source(retention="denied")):
            self.receipts["x"] = invalid
            with self.assertRaises(PermissionError):
                self.store.freeze("x", PAGE)
        with self.assertRaises(TypeError):
            self.store.freeze("a", PAGE, authorized=True)
        self.assertEqual(self.store.history(LATER), [])
        first = self.store.freeze("a", PAGE)
        del self.receipts["a"]
        with self.assertRaises(PermissionError):
            self.store.evidence(first["evidence_id"])
        with self.assertRaises(PermissionError):
            self.store.verified_events(CLOSE)

    def test_invalid_clocks_and_locators(self):
        for change in (dict(start=-1), dict(page=False), dict(end=len(PAGE)+1),
                       dict(start=5, end=5), dict(available_at="2025-01-06T09:00:00"),
                       dict(published_at=CLOSE), dict(received_at=TUE), dict(processed_at=""),
                       dict(processed_at="2025-01-06T12:00:00+24:00"),
                       dict(relation="revision", previous_revision="r1")):
            with self.subTest(change=change), self.assertRaises(ValueError):
                self.freeze(source(**change))
        with self.assertRaises(ValueError):
            self.store.verified_events("2025-01-06")
        self.assertEqual(self.store.history(LATER), [])

    def test_id_conflict_and_persistence(self):
        first = self.task()
        self.store.freeze("a", PAGE)
        self.db.commit()
        restored = build_intake(self.db, self.receipts)
        self.assertEqual(restored.task(first["research_id"]), first)
        self.assertFalse(restored.freeze("a", PAGE)["triggered"])
        with self.assertRaises(ValueError):
            self.task(question="改题")
        with self.assertRaises(ValueError):
            self.freeze(source(text=UPDATED), UPDATED)
        self.receipts["a"] = source()
        self.assertEqual(restored.verified_events(CLOSE)[0]["title"], "季度利润公告")

    def test_tampered_body_is_rejected(self):
        item = self.store.freeze("a", PAGE)
        self.db.execute("UPDATE inv_intake_evidence SET body=replace(body, '120.00', '999.99')")
        with self.assertRaises(ValueError):
            self.store.evidence(item["evidence_id"])
        with self.assertRaises(ValueError):
            self.store.verified_events(CLOSE)

    def test_caller_rollback_and_failed_freeze(self):
        self.db.execute("BEGIN")
        intake.install(self.db)
        self.store.freeze("a", PAGE)
        task = self.task()
        del self.receipts["a"]
        with self.assertRaises(PermissionError):
            self.store.freeze("b", UPDATED)
        self.assertEqual(self.db.execute("SELECT COUNT(*) FROM inv_intake_evidence").fetchone()[0], 1)
        self.assertEqual(self.store.task(task["research_id"]), task)
        self.db.rollback()
        self.assertEqual(self.store.history(LATER), [])
        with self.assertRaises(KeyError):
            self.store.task(task["research_id"])
        self.assertTrue(self.freeze(source())["triggered"])
        self.db.rollback()
        self.assertEqual(self.store.history(LATER), [])

    def test_late_arrival_of_earlier_mirror_does_not_retrigger(self):
        self.assertTrue(self.freeze(source(processed_at=CLOSE))["triggered"])
        self.assertFalse(self.freeze(source("mirror", source_id="news"))["triggered"])
        self.assertEqual(len(self.store.verified_events(OPEN)[0]["sources"]), 1)

    def test_separate_security_and_event_type(self):
        self.store.freeze("a", PAGE)
        foreign = self.freeze(source("foreign", security_id="sec-02"))
        self.freeze(source("news", event_type="news"))
        self.assertEqual(len(self.store.verified_events(OPEN)), 3)
        self.assertEqual(len(self.store.verified_events(OPEN, security_id="sec-01")), 2)
        with self.assertRaises(ValueError):
            self.store.cite(self.task()["research_id"], foreign["evidence_id"], linked_at=CLOSE)

    def test_disagreeing_copy_is_not_merged_as_verified(self):
        self.store.freeze("a", PAGE)
        item = self.freeze(source("x", UPDATED, source_id="feed"), UPDATED)
        self.assertFalse(item["triggered"])
        self.assertEqual(item["status"], "conflict")
        self.assertEqual(len(self.store.history(CLOSE)[0]["evidence_ids"]), 2)
        self.assertEqual(self.store.verified_events(CLOSE), [])

    def test_fork_and_missing_parent(self):
        self.store.freeze("b", UPDATED)
        self.assertEqual(self.store.verified_events(TUE), [])
        self.store.freeze("a", PAGE)
        self.freeze(correction(receipt_id="c", revision_id="r3"), UPDATED)
        self.assertEqual(len(self.store.history(TUE)), 3)
        self.assertEqual(self.store.verified_events(TUE), [])

    def test_transitive_impact_and_stale_citation(self):
        old = self.store.freeze("a", PAGE)
        self.store.cite(self.task()["research_id"], old["evidence_id"], fields=["sales"],
                        linked_at=CLOSE, card_id="first")
        self.store.freeze("b", UPDATED)
        next_version = correction(receipt_id="c", revision_id="r3", previous_revision="r2",
                                  available_at=LATER, processed_at=LATER, changed_fields=("sales",))
        self.assertEqual(self.freeze(next_version, UPDATED)["affected_cards"], ["first"])
        with self.assertRaises(ValueError):
            self.store.cite(self.task("late", as_of=LATER)["research_id"], old["evidence_id"],
                            linked_at=LATER)

    def test_no_invalid_question_inputs(self):
        for change in (dict(priority=True), dict(question="  "), dict(question="？"),
                       dict(origin="approved"), dict(path="trade"), dict(missing="财报"),
                       dict(as_of="2025-01-01")):
            with self.subTest(change=change), self.assertRaises(ValueError):
                self.task(**change)

    def test_excerpt_rights_bound_to_exact_range(self):
        for change in (dict(start=0), dict(excerpt_sha256=None), dict(excerpt_sha256="0"*64)):
            with self.subTest(change=change), self.assertRaises(ValueError):
                self.freeze(source(retention="excerpt", **change))
        self.assertEqual(self.store.history(LATER), [])

    def test_conflicting_mapping_cannot_create_another_trigger(self):
        self.store.freeze("a", PAGE)
        second = self.freeze(source("x", document_id="changed", processed_at=TUE))
        self.assertFalse(second["triggered"])
        self.assertEqual(second["reason"], "ambiguous_announcement")
        self.assertEqual(len(self.store.verified_events(CLOSE)), 1)
        self.assertEqual(self.store.verified_events(TUE), [])

    def test_late_read_of_revision_keeps_initial_until_ready(self):
        self.store.freeze("a", PAGE)
        self.freeze(correction(processed_at=LATER), UPDATED)
        self.assertEqual([r["revision_id"] for r in self.store.history(TUE) if r["current"]], ["r2"])
        self.assertEqual(self.store.verified_events(TUE)[0]["revision_id"], "r1")
        self.assertEqual(self.store.verified_events(LATER)[0]["revision_id"], "r2")

    def test_unconfirmed_similar_titles_stay_separate(self):
        first = self.store.freeze("a", PAGE)
        duplicate = self.freeze(source("other", title="季度利润通告", document_id="another",
                                       announcement_id="issuer-52"))
        self.assertEqual(duplicate["related"], [first["event_id"]])
        self.assertEqual(len(self.store.verified_events(CLOSE)), 2)

    def test_late_parent_resolves_revision_once(self):
        orphan = self.store.freeze("b", UPDATED)
        self.assertEqual(orphan["trigger_ids"], [])
        late = self.freeze(source(received_at=LATER, processed_at=LATER))
        self.assertFalse(late["triggered"])
        self.assertEqual(late["trigger_ids"], [orphan["event_id"]])
        self.assertEqual(self.store.freeze("a", PAGE)["trigger_ids"], [])
        self.assertEqual(self.store.freeze("b", UPDATED)["trigger_ids"], [])
        self.assertEqual(self.store.verified_events(TUE), [])
        self.assertEqual(self.store.verified_events(LATER)[0]["event_id"], orphan["event_id"])

    def test_earlier_parent_backfill_triggers_pending_revision_without_replay(self):
        orphan = self.store.freeze("b", UPDATED)
        self.assertEqual(orphan["trigger_ids"], [])
        self.assertEqual(self.store.verified_events(TUE), [])

        parent = self.store.freeze("a", PAGE)
        self.assertEqual(self.store.verified_events(CLOSE)[0]["event_id"], parent["event_id"])
        self.assertEqual(self.store.verified_events(TUE)[0]["event_id"], orphan["event_id"])
        retry = self.store.freeze("b", UPDATED)
        self.assertEqual(parent["trigger_ids"] + retry["trigger_ids"],
                         [parent["event_id"], orphan["event_id"]])
        self.assertEqual(parent["trigger_ids"], [parent["event_id"], orphan["event_id"]])
        self.assertFalse(retry["inserted"])
        self.assertEqual(retry["trigger_ids"], [])
        self.assertEqual(self.store.freeze("a", PAGE)["trigger_ids"], [])

    def test_replayed_revision_recovers_lead_missing_from_older_database(self):
        self.store.freeze("a", PAGE)
        revision = self.store.freeze("b", UPDATED)
        self.db.execute("DELETE FROM inv_intake_leads WHERE id=?", (revision["event_id"],))
        self.db.commit()
        restored = build_intake(self.db, self.receipts)

        retry = restored.freeze("b", UPDATED)
        self.assertFalse(retry["inserted"])
        self.assertTrue(retry["triggered"])
        self.assertEqual(retry["trigger_ids"], [revision["event_id"]])
        self.assertEqual(restored.freeze("b", UPDATED)["trigger_ids"], [])

    def test_earlier_parent_backfill_does_not_trigger_disputed_revision(self):
        self.store.freeze("b", UPDATED)
        self.freeze(correction(receipt_id="fork", revision_id="r3", available_at=LATER,
                               processed_at=LATER), UPDATED)

        parent = self.store.freeze("a", PAGE)
        self.assertEqual(parent["trigger_ids"], [parent["event_id"]])
        self.assertEqual(self.store.verified_events(LATER), [])

    def test_backfill_recovers_each_material_revision_that_was_current_once(self):
        second = self.store.freeze("b", UPDATED)
        third = self.freeze(correction(receipt_id="c", revision_id="r3", previous_revision="r2",
                                       published_at=LATER, available_at=LATER, processed_at=LATER,
                                       received_at=LATER, changed_fields=("sales",)), UPDATED)
        self.assertEqual(second["trigger_ids"] + third["trigger_ids"], [])
        parent = self.store.freeze("a", PAGE)
        self.assertEqual(parent["trigger_ids"],
                         [parent["event_id"], second["event_id"], third["event_id"]])
        self.assertEqual(self.store.verified_events(TUE)[0]["changed_fields"], ["profit"])
        self.assertEqual(self.store.verified_events(LATER)[0]["changed_fields"], ["sales"])
        self.assertEqual(self.store.freeze("b", UPDATED)["trigger_ids"], [])

    def test_isolated_verified_events_keep_independent_announcement_and_report_gap(self):
        original = self.store.freeze("a", PAGE)
        self.store.freeze("b", UPDATED)
        independent = self.freeze(source("other", announcement_id="issuer-18", document_id="other"))
        self.assertEqual(len(self.store.verified_events(TUE, security_id="sec-01")), 2)
        del self.receipts["a"]

        with self.assertRaises(PermissionError):
            self.store.verified_events(TUE, security_id="sec-01")
        with self.assertRaises(PermissionError):
            self.store.evidence(original["evidence_id"])
        results = self.store.verified_events_by_announcement(TUE, security_id="sec-01")
        self.assertEqual([e["event_id"] for e in results["events"]], [independent["event_id"]])
        self.assertEqual(results["gaps"], [{"family_id": original["family_id"],
                                            "reason": "permission_denied"}])
        self.assertEqual(results["events"][0]["related"], [])
        self.assertNotIn(PAGE, repr(results))
        self.assertNotIn(UPDATED, repr(results))

    def test_isolated_verified_events_respect_cutoffs_for_revoked_revision(self):
        original = self.store.freeze("a", PAGE)
        self.freeze(correction(processed_at=LATER), UPDATED)
        del self.receipts["b"]

        for at, known in ((TUE, None), (LATER, TUE)):
            with self.subTest(at=at, known=known):
                result = self.store.verified_events_by_announcement(at, known_as_of=known)
                self.assertEqual([e["event_id"] for e in result["events"]], [original["event_id"]])
                self.assertEqual(result["gaps"], [])
        result = self.store.verified_events_by_announcement(LATER)
        self.assertEqual(result, {"events": [], "gaps": [{"family_id": original["family_id"],
                                                          "reason": "permission_denied"}]})

    def test_isolated_verified_events_do_not_swallow_integrity_errors(self):
        self.store.freeze("a", PAGE)
        self.db.execute("UPDATE inv_intake_evidence SET body=replace(body, '120.00', '999.99')")
        with self.assertRaisesRegex(ValueError, "intake integrity failure"):
            self.store.verified_events_by_announcement(CLOSE)

    def test_replay_history_does_not_backdate_a_late_read(self):
        self.store.freeze("a", PAGE)
        self.freeze(correction(processed_at=LATER), UPDATED)
        replay = self.store.history(TUE, known_as_of=LATER)
        self.assertEqual([e["revision_id"] for e in replay], ["r1"])
        self.assertTrue(replay[0]["current"])
        self.assertEqual(self.store.history(TUE)[-1]["revision_id"], "r2")
        self.assertEqual(self.store.history(LATER, known_as_of=LATER)[-1]["revision_id"], "r2")

    def test_revoked_announcement_does_not_block_independent_intake(self):
        old = self.store.freeze("a", PAGE)
        del self.receipts["a"]
        other = source("other", announcement_id="issuer-18", document_id="other")
        result = self.freeze(other)
        self.assertTrue(result["triggered"])
        self.assertEqual(result["related"], [])
        self.assertFalse(self.freeze(other)["triggered"])
        with self.assertRaises(PermissionError):
            self.store.freeze("b", UPDATED)
        self.assertEqual(self.store.verified_events_by_announcement(TUE)["gaps"],
                         [{"family_id": old["family_id"], "reason": "permission_denied"}])

    def test_citation_checks_revocations_within_its_own_announcement(self):
        self.store.freeze("a", PAGE)
        other = self.freeze(source("other", announcement_id="issuer-18", document_id="other"))
        task_id = self.task()["research_id"]
        del self.receipts["a"]
        link = self.store.cite(task_id, other["evidence_id"], linked_at=CLOSE)
        self.assertEqual(link["event_id"], other["event_id"])
        self.receipts["a"] = source()
        mirror = self.freeze(source("mirror", source_id="copy"))
        del self.receipts["a"]
        with self.assertRaises(PermissionError):
            self.store.cite(task_id, mirror["evidence_id"], linked_at=CLOSE)

    def test_disputed_parent_mapping_cannot_leave_superseded_original_current(self):
        self.store.freeze("a", PAGE)
        self.freeze(correction(document_id="other"), UPDATED)
        self.assertEqual([r["revision_id"] for r in self.store.verified_events(CLOSE)], ["r1"])
        self.assertEqual([r["revision_id"] for r in self.store.verified_events(TUE)], [])
        self.assertTrue(all(r["status"] == "conflict" for r in self.store.history(TUE)))

    def test_repeated_request_keeps_the_original_identity_decision(self):
        pending = self.task(subject="pending")
        self.store.identify = lambda subject, at: "sec-01"
        self.assertEqual(self.task(subject="pending"), pending)
        self.assertEqual(pending["status"], "pending_identity")
        self.assertEqual(self.task("resolved", subject="pending")["status"], "research")
        with self.assertRaises(ValueError):
            self.task(subject="different")

    def test_original_offsets_are_frozen_alongside_normalized_times(self):
        item = self.store.freeze("a", PAGE)
        data = self.store.evidence(item["evidence_id"])["source"]
        self.assertEqual(data["published_at"], "2025-01-06T14:00:00.000000+00:00")
        self.assertEqual(data.get("source_clocks"), dict(published_at=MON, available_at=MON,
                                                       received_at=MON, processed_at=OPEN))
        self.receipts["a"] = source(published_at="2025-01-06T14:00:00Z")
        with self.assertRaises(PermissionError):
            self.store.evidence(item["evidence_id"])

    def test_missing_copy_cannot_rebind_the_same_receipt_to_another_original(self):
        saved = self.store.freeze("a", PAGE)
        with self.assertRaises(ValueError):
            self.freeze(source(text=UPDATED), None)
        self.receipts["a"] = source()
        self.assertEqual(self.store.evidence(saved["evidence_id"])["content"], PAGE)
        self.assertEqual(self.store.verified_events(CLOSE)[0]["missing_ids"], [])

    def test_unknown_source_offset_is_not_an_explicit_utc_offset(self):
        with self.assertRaises(ValueError):
            self.freeze(source(published_at="2025-01-06T14:00:00-00:00"))
        self.assertEqual(self.store.history(CLOSE), [])

    def test_utc_only_legacy_record_can_be_read_and_retried_without_rewriting(self):
        saved = self.store.freeze("a", PAGE)
        key = saved["evidence_id"]
        legacy = self.store.evidence(key)
        del legacy["source"]["source_clocks"]
        body = json.dumps(legacy, ensure_ascii=False, sort_keys=True, separators=(",", ":"))
        payload = json.dumps(["evidence", key, body], ensure_ascii=False, separators=(",", ":"))
        self.db.execute("UPDATE inv_intake_evidence SET body=?,digest=? WHERE id=?",
                        (body, sha256(payload.encode()).hexdigest(), key))
        self.assertFalse(self.store.freeze("a", PAGE)["inserted"])
        self.assertEqual(self.store.evidence(key), legacy)
        self.receipts["a"] = source(location="different")
        with self.assertRaises(PermissionError):
            self.store.evidence(key)
