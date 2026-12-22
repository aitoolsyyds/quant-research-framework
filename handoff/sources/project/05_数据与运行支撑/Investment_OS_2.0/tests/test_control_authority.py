"""D00-04 through D00-07. All sources, users and receipts are offline fixtures."""
import sqlite3
import unittest

from domains.control import authority


NOW = "2026-01-05T10:00:00Z"
EARLIER = "2026-01-05T09:00:00Z"
LATER = "2026-01-05T11:00:00Z"
TERMS_HASH = "c600b3561f06be12b5e941361b3a875d04ca6f64d87acb7033d84389a3ae20c0"

PROBE = dict(task_id="job-1", provider="alpha", account="acct-a", node="local",
             node_role="reviewer", tool="native-cli", scope="review", event_id="p1",
             outcome="passed", native_receipt="fixture/native/alpha/1", observed_at=EARLIER)
BUDGET = dict(resource_id="analysis-seat", provider="alpha", account="acct-a",
              subscription="licensed", version="v1", currency="USD", limit_minor=1000,
              used_minor=760, unit_price_minor=25, billing_receipt="fixture/bill/1",
              tasks=["job-1", "job-2"], quota_state="available", event_id="b1",
              decision_id="budget-policy", revision=1, observed_at=EARLIER)
ISSUE = dict(case_id="broken-1", issue_id="db-timeout", event_id="i1", error_code="ETIMEDOUT", location="node/a",
             evidence="trace-1", impact="job-1 has no receipt", priority="high", owner="review-team",
             recovery_condition="matching receipt on rerun", measure="inspected log", next_step="rerun")
REVIEW = dict(issue_id=ISSUE["issue_id"], event_id="i3", previous_event="i1", source_ref="audit-1")
DECISION = dict(decision_id="policy", actor="test-human", subject="acct-a", revision=1,
                object_id="sample", object_version="v1", scope="research.read", currency="USD",
                max_minor=0, issued_at=EARLIER, valid_from=EARLIER, expires_at=LATER,
                source_sha256="a" * 64, disposition="grant")
CHECK = dict(decision_id="policy", revision=1, subject="acct-a", scope="research.read",
             object_id="sample", object_version="v1", amount_minor=0, currency="USD")


class AuthorityTests(unittest.TestCase):
    def setUp(self):
        self.db = sqlite3.connect(":memory:")
        self.addCleanup(self.db.close)
        self.db.row_factory = sqlite3.Row
        self.db.execute("PRAGMA foreign_keys=ON")
        self.db.execute("BEGIN IMMEDIATE")
        authority.install(self.db)
        self.sources = {
            "fixture/user/1": DECISION.copy(),
            "fixture/budget/1": dict(DECISION, decision_id="budget-policy", object_id="analysis-seat",
                                     scope="budget.configure", object_version=TERMS_HASH, max_minor=1000),
        }

    def act(self, action, p, now=NOW):
        return authority.handle(self.db, action, p, now=now)

    def ingest(self, ref, now=NOW):
        return authority.import_verified_decision(self.db, ref, now=now, verifier=self.sources.get)

    def budget(self):
        return self.act("budget", {"resource_id": "analysis-seat"})

    def capabilities(self):
        return self.act("capabilities", {"task_id": "job-1"})

    def packet(self, source="audit-1", rows=None, **change):
        from domains.control.contracts import digest
        from test_performance_lifecycle import ctx, pins, retest
        events = self.act("issue", {"issue_id": ISSUE["issue_id"]})["history"]
        first = next(e for e in reversed(events) if "review" not in e)
        original = authority.issue_snapshot(first)
        attempt = retest(6, issue_digest=digest(original))
        attempt.update(change)
        attempts = [attempt] if rows is None else rows
        return dict(context=dict(ctx(9), source_ref=source), attempts=attempts,
                    trusted=pins(issue=original, attempts=attempts))

    def submit(self, request, packet, now="2026-01-10T11:00:00Z"):
        return authority.handle(self.db, "close_issue", request, now=now,
                                issue_verifier={packet["context"]["source_ref"]: packet}.get)

    def test_reduced_close_cannot_bypass_verifier(self):
        self.act("record_issue", {k: ISSUE[k] for k in authority.ISSUE_FIELDS})
        old = dict(issue_id=ISSUE["issue_id"], event_id="close", previous_event="i1",
                   retest_result="passed", retest_evidence="local-claim")
        with self.assertRaises(ValueError):
            self.act("close_issue", old)
        with self.assertRaises(ValueError):
            self.act("close_issue", REVIEW)
        self.assertEqual(self.act("issues", {})["items"][0]["status"], "open")

    def test_review_replays_exact_case_and_keeps_rejected_attempts(self):
        from domains.control.contracts import digest
        from test_performance_lifecycle import retest
        first = self.act("record_issue", ISSUE)
        original = authority.issue_snapshot(first)
        for changes, reason in ((dict(tester="review-team"), "self_review"),
                                (dict(tester="editor"), "self_review"),
                                (dict(case_id="another"), "different_case"),
                                (dict(retest_result="failed"), "retest_failed")):
            with self.subTest(reason=reason):
                self.db.execute("SAVEPOINT trial")
                packet = self.packet(**changes)
                event = self.submit(REVIEW, packet)
                self.assertEqual(event["status"], "open")
                self.assertIn(reason, event["review"]["reasons"])
                self.assertEqual(event["review"]["issue"], original)
                following = dict(REVIEW, previous_event="i3", event_id="i5", source_ref="audit-2")
                passed = retest(8, issue_digest=digest(original))
                with self.assertRaises(ValueError):
                    self.submit(following, self.packet("audit-2", [passed]))
                both = self.packet("audit-2", packet["attempts"] + [passed])
                closed = self.submit(following, both)
                self.assertEqual(closed["status"], "closed")
                self.assertEqual(closed["review"]["attempts"], both["attempts"])
                self.assertEqual(self.act("issues", {})["items"], [closed])
                self.db.execute("ROLLBACK TO trial")
                self.db.execute("RELEASE trial")

    def test_review_pins_times_identity_and_replay(self):
        self.act("record_issue", ISSUE)
        with self.assertRaises(ValueError):
            self.act("record_issue", dict(ISSUE, event_id="new", case_id="other"))
        for change in (dict(case_id="changed"), dict(tester="owner"), dict(retest_evidence="tamper")):
            packet = self.packet()
            packet["attempts"][0].update(change)
            with self.assertRaises(ValueError):
                self.submit(REVIEW, packet)
        for packet in (self.packet(issue_digest="0" * 64), self.packet("wrong"),
                       self.packet(fixed_at=EARLIER), self.packet(retest_evidence="trace-1"),
                       self.packet(received_at="2026-01-12T10:00:00Z")):
            with self.assertRaises(ValueError):
                self.submit(REVIEW, packet)
        with self.assertRaises(ValueError):
            self.submit(REVIEW, self.packet(), LATER)
        self.assertEqual(len(self.act("issue", {"issue_id": ISSUE["issue_id"]})["history"]), 1)
        saved = self.submit(REVIEW, self.packet())
        self.assertEqual(self.submit(REVIEW, self.packet()), saved)
        with self.assertRaises(ValueError):
            self.submit(REVIEW, self.packet(tester="replacement"))
        with self.assertRaises(ValueError):
            self.submit(dict(REVIEW, event_id="second"), self.packet())


    def test_reversed_receipts_never_grant_or_revive_prior_revision(self):
        first = self.ingest("fixture/user/1")
        for kind, status in (("grant", "decision_time_conflict"), ("deny", "denied"), ("revoke", "revoked")):
            with self.subTest(kind=kind):
                self.db.execute("SAVEPOINT stream")
                try:
                    self.sources["second"] = dict(DECISION, revision=2, disposition=kind, source_sha256="b"*64)
                    second = self.ingest("second", EARLIER)
                    self.assertEqual(self.ingest("second"), second)
                    self.assertEqual(self.act("check_decision", CHECK)["status"], "revision_mismatch")
                    self.assertEqual(self.act("check_decision", dict(CHECK, revision=2))["status"], status)
                    self.assertEqual(self.act("decision", {"decision_id": "policy"})["history"], [first, second])
                    self.sources["third"] = dict(DECISION, revision=3, source_sha256="c"*64)
                    self.ingest("third")
                    self.assertEqual(self.act("check_decision", dict(CHECK, revision=3))["status"],
                                     "decision_time_conflict")
                finally:
                    self.db.execute("ROLLBACK TO stream")
                    self.db.execute("RELEASE stream")

    def test_same_instant_versions_and_legacy_time_conflict(self):
        self.ingest("fixture/user/1")
        self.sources["second"] = dict(DECISION, revision=2, source_sha256="b"*64)
        self.ingest("second", "2026-01-05T21:00:00+11:00")
        request = dict(CHECK, revision=2)
        self.assertEqual(self.act("check_decision", request)["status"], "applicable")
        self.db.execute("UPDATE control_authority_event SET recorded_at=? WHERE event_id='second'",
                        ("2026-01-05T09:59:59.999999+00:00",))
        before = self.db.total_changes
        self.assertEqual(self.act("check_decision", request)["status"], "decision_time_conflict")
        self.assertEqual(self.db.total_changes, before)

    def test_reversed_budget_amendment_cannot_unbind_a_task(self):
        self.ingest("fixture/budget/1")
        self.act("record_budget", BUDGET)
        updated = dict(BUDGET, event_id="b2", observed_at=NOW, revision=2, tasks=["job-2"])
        self.sources["amend"] = dict(self.sources["fixture/budget/1"], revision=2,
                                     object_version=authority.budget_terms_digest(updated))
        self.ingest("amend", EARLIER)
        self.act("record_budget", updated)
        report = self.budget()
        self.assertEqual(report["approval"]["status"], "decision_time_conflict")
        self.assertIsNone(report["remaining_minor"])
        self.assertEqual(report["affected_tasks"], ["job-1", "job-2"])

    def test_D00_04_ok(self):
        self.act("record_probe", PROBE)
        self.act("record_probe", dict(PROBE, scope="publish", event_id="p2", outcome="declared",
                                      native_receipt=None))
        report = self.capabilities()
        self.assertEqual([r["scope"] for r in report["available"]], ["review"])
        self.assertEqual(report["available"][0]["native_receipt"], PROBE["native_receipt"])
        self.assertEqual(len(report["items"]), 2)
        self.assertFalse(self.act("capabilities", {"task_id": "different-task"})["items"])

    def test_D00_04_error(self):
        for state in ("unauthenticated", "missing_tool", "permission_unknown", "permission_denied",
                      "rate_limited", "unknown"):
            self.act("record_probe", dict(PROBE, node=state, event_id=state, outcome=state))
        report = self.capabilities()
        self.assertFalse(report["available"])
        self.assertNotIn("quota_exhausted", [r["outcome"] for r in report["items"]])
        with self.assertRaises(ValueError):
            self.act("record_probe", dict(PROBE, outcome="quota_exhausted", native_receipt=None))
        with self.assertRaises(ValueError):
            self.act("record_probe", dict(PROBE, role="admin"))

    def test_D00_04_acceptance(self):
        self.act("record_probe", PROBE)
        for vendor, outcome in (("beta", "unauthenticated"), ("gamma", "quota_exhausted")):
            self.act("record_probe", dict(PROBE, provider=vendor, event_id=vendor, outcome=outcome,
                                          native_receipt=f"fixture/{vendor}/cli"))
        report = self.capabilities()
        self.assertEqual({r["provider"]: r["outcome"] for r in report["items"]},
                         {"alpha": "passed", "beta": "unauthenticated", "gamma": "quota_exhausted"})
        self.assertEqual([r["provider"] for r in report["available"]], ["alpha"])
        self.act("record_probe", dict(PROBE, outcome="unauthenticated", event_id="p2",
                                      native_receipt="fixture/native/alpha/2", observed_at=NOW))
        self.assertFalse(self.capabilities()["available"])
        with self.assertRaises(ValueError):
            self.act("record_probe", dict(PROBE, event_id="stale"))
        self.assertFalse(self.capabilities()["available"])

    def test_probes_require_consistent_native_evidence(self):
        self.act("record_probe", PROBE)
        self.act("record_probe", PROBE)
        self.assertEqual(len(self.capabilities()["available"]), 1)
        for field in ("provider", "account", "node", "node_role", "tool", "scope", "task_id",
                      "observed_at", "outcome"):
            with self.subTest(field=field):
                self.db.execute("SAVEPOINT conflict")
                try:
                    changed = dict(PROBE, event_id="copy")
                    changed[field] = {"observed_at": NOW, "outcome": "unauthenticated"}.get(field, "other")
                    if field == "outcome":
                        changed["observed_at"] = NOW
                    self.act("record_probe", changed)
                    self.assertFalse(self.capabilities()["available"])
                    self.assertFalse(self.act("capabilities", {"task_id": changed["task_id"]})["available"])
                    self.assertEqual(self.db.execute("SELECT count(*) FROM control_authority_event").fetchone()[0], 2)
                finally:
                    self.db.execute("ROLLBACK TO conflict")
                    self.db.execute("RELEASE conflict")
        self.act("record_probe", dict(PROBE, provider="beta", event_id="copy"))
        self.act("record_probe", dict(PROBE, event_id="new", observed_at=NOW, native_receipt="separate"))
        report = self.capabilities()
        self.assertEqual([p["event_id"] for p in report["available"]], ["new"])
        self.assertEqual(report["conflicted_events"], ["copy"])

    def test_issue_retest_cannot_predate_failure(self):
        self.act("record_issue", ISSUE)
        packet = self.packet()
        with self.assertRaisesRegex(ValueError, "issue clock"):
            self.submit(REVIEW, packet, EARLIER)
        self.assertEqual(self.act("issues", {})["items"][0]["status"], "open")
        self.assertEqual(self.submit(REVIEW, packet)["status"], "closed")
        with self.assertRaisesRegex(ValueError, "issue clock"):
            self.act("record_issue", dict(ISSUE, event_id="new"), NOW)
        self.assertEqual(len(self.act("issue", {"issue_id": ISSUE["issue_id"]})["history"]), 2)

    def test_D00_05_ok(self):
        self.ingest("fixture/budget/1")
        self.act("record_budget", BUDGET)
        report = self.budget()
        self.assertEqual(report["history"][-1]["used_minor"], 760)
        self.assertEqual(report["remaining_minor"], 240)
        self.assertEqual(report["status"], "within_budget")
        self.assertEqual(report["affected_tasks"], [])
        self.act("record_budget", dict(BUDGET, event_id="b2", used_minor=986, observed_at=NOW))
        self.assertEqual(self.budget()["status"], "insufficient")
        self.assertEqual(self.budget()["affected_tasks"], ["job-1", "job-2"])
        self.act("record_budget", dict(BUDGET, event_id="b3", used_minor=1001, quota_state="unknown",
                                       observed_at="2026-01-05T10:01:00Z"), now="2026-01-05T10:02:00Z")
        report = self.act("budget", {"resource_id": "analysis-seat"}, now="2026-01-05T10:02:00Z")
        self.assertEqual((report["status"], report["remaining_minor"]), ("insufficient", -1))

    def test_D00_05_error(self):
        self.ingest("fixture/budget/1")
        self.act("record_budget", dict(BUDGET, billing_receipt=None, used_minor=None, quota_state="unknown"))
        report = self.budget()
        self.assertIsNone(report["remaining_minor"])
        self.assertEqual(report["status"], "unknown")
        self.assertEqual(report["affected_tasks"], BUDGET["tasks"])
        self.assertNotIn("switch_to_paid", authority.WRITE_ACTIONS)
        for field in ("limit_minor", "used_minor", "unit_price_minor"):
            for invalid in (True, -1, 2**63, 0.01, "0.01"):
                with self.subTest(field=field, invalid=invalid), self.assertRaises(ValueError):
                    self.act("record_budget", {**BUDGET, field: invalid})
        with self.assertRaises(ValueError):
            self.act("record_budget", dict(BUDGET, quota_state="exhausted", billing_receipt=None))

    def test_D00_05_acceptance(self):
        self.act("record_budget", dict(BUDGET, limit_minor=None))
        self.assertEqual(self.budget()["status"], "unknown")
        self.assertEqual(self.budget()["affected_tasks"], ["job-1", "job-2"])
        self.ingest("fixture/budget/1")
        self.act("record_budget", dict(BUDGET, event_id="b2", observed_at=NOW, quota_state="exhausted"))
        self.assertEqual(self.budget()["status"], "quota_exhausted")
        self.assertEqual(self.budget()["affected_tasks"], ["job-1", "job-2"])
        revised = dict(BUDGET, event_id="b3", observed_at=LATER, tasks=["job-2"], unit_price_minor=90)
        self.act("record_budget", revised, now=LATER)
        report = self.act("budget", {"resource_id": "analysis-seat"}, now=LATER)
        self.assertEqual(report["approval"]["status"], "scope_mismatch")
        self.assertIsNone(report["remaining_minor"])
        self.assertEqual([(r["unit_price_minor"], r["tasks"]) for r in report["history"]],
                         [(25, ["job-1", "job-2"]), (25, ["job-1", "job-2"]), (90, ["job-2"])])
        self.assertEqual(report["history"][-1]["tasks"], ["job-2"])
        self.assertEqual(report["affected_tasks"], ["job-1", "job-2"])

    def test_D00_06_ok(self):
        self.act("record_issue", ISSUE)
        listing = self.act("issues", {})
        self.assertEqual(len(listing["items"]), 1)
        record = listing["items"][0]
        for field in ("owner", "next_step", "recovery_condition", "impact", "measure"):
            self.assertEqual(record[field], ISSUE[field])
        self.assertEqual(record["status"], "open")
        self.assertEqual(self.act("check_decision", CHECK)["status"], "missing")

    def test_D00_06_error(self):
        self.db.execute("""CREATE TRIGGER test_write_failure BEFORE INSERT ON control_authority_event
                           BEGIN SELECT RAISE(ABORT, 'fixture storage error'); END""")
        with self.assertRaisesRegex(ValueError, "issue record failed: fixture storage error"):
            self.act("record_issue", ISSUE)
        self.assertEqual(self.act("issues", {})["items"], [])

    def test_D00_06_acceptance(self):
        self.act("record_issue", ISSUE)
        self.act("record_issue", dict(ISSUE, event_id="i2", evidence="trace-2"))
        report = self.act("issue", {"issue_id": "db-timeout"})
        self.assertEqual([r["evidence"] for r in report["history"]], ["trace-1", "trace-2"])
        self.assertEqual(report["current"]["status"], "open")
        close = dict(REVIEW, previous_event="i2")
        packet = self.packet(retest_evidence="trace-pass")
        with self.assertRaises(ValueError):
            self.submit(REVIEW, packet)
        with self.assertRaises(ValueError):
            self.submit(close, self.packet(retest_evidence="trace-1"))
        self.assertEqual(self.submit(close, packet)["status"], "closed")
        self.act("record_issue", dict(ISSUE, event_id="i4", evidence="trace-4"), "2026-01-11T10:00:00Z")
        self.assertEqual(self.submit(close, packet)["event_id"], "i3")
        report = self.act("issue", {"issue_id": "db-timeout"})
        self.assertEqual(report["current"]["status"], "open")
        self.assertEqual(len(report["history"]), 4)
        self.assertEqual(report["history"][2]["retest_evidence"], "trace-pass")

    def test_D00_07_ok(self):
        self.assertEqual(self.act("check_decision", CHECK)["status"], "missing")
        self.ingest("fixture/user/1")
        self.assertEqual(self.act("check_decision", CHECK),
                         {"status": "applicable", "source_ref": "fixture/user/1", "revision": 1})
        self.assertEqual(self.act("decision", {"decision_id": "policy"})["current"]["actor"], "test-human")
        for field, value in (("subject", "other"), ("object_id", "other"), ("object_version", "v2"),
                             ("currency", "AUD")):
            self.assertEqual(self.act("check_decision", {**CHECK, field: value})["status"], "scope_mismatch")
        self.assertEqual(self.act("check_decision", dict(CHECK, amount_minor=1))["status"], "amount_exceeded")

    def test_D00_07_error(self):
        for action in ("import_verified_decision", "approve", "record_decision"):
            self.assertNotIn(action, authority.WRITE_ACTIONS)
            with self.assertRaises(ValueError):
                self.act(action, dict(DECISION, user="test-human", approved=True))
        for p in (dict(CHECK, approved=True), dict(CHECK, role="user"), dict(CHECK, now=EARLIER)):
            with self.assertRaises(ValueError):
                self.act("check_decision", p)
        with self.assertRaises(PermissionError):
            authority.import_verified_decision(self.db, "fixture/user/1", now=NOW)
        with self.assertRaises(PermissionError):
            self.ingest("model-says-user-approved")
        self.assertEqual(self.act("decision", {"decision_id": "policy"})["history"], [])
        self.ingest("fixture/user/1")
        self.assertEqual(self.act("check_decision", dict(CHECK, revision=2))["status"], "revision_mismatch")
        self.assertEqual(self.act("check_decision", CHECK, now=LATER)["status"], "outside_window")

    def test_D00_07_acceptance(self):
        self.ingest("fixture/user/1")
        for forbidden in ("trade.live_order", "strategy.adopt", "policy.change", "cost.increase"):
            self.assertEqual(self.act("check_decision", dict(CHECK, scope=forbidden))["status"], "scope_mismatch")
        self.sources["fixture/user/2"] = dict(DECISION, disposition="revoke", revision=2, issued_at=NOW,
                                               valid_from=NOW, source_sha256="b" * 64)
        self.ingest("fixture/user/2")
        self.ingest("fixture/user/1")
        self.assertEqual(self.act("check_decision", CHECK)["status"], "revision_mismatch")
        self.assertEqual(self.act("check_decision", dict(CHECK, revision=2))["status"], "revoked")
        self.assertEqual(len(self.act("decision", {"decision_id": "policy"})["history"]), 2)

    def test_native_input_validation_and_version_sequence(self):
        for patch in ({"revision": True}, {"revision": 2}, {"source_sha256": "short"}, {"issued_at": LATER},
                      {"valid_from": LATER}, {"expires_at": "2026-01-05"}, {"expires_at": "yesterday"},
                      {"max_minor": -2}, {"approved": True}, {"disposition": "suggest"},
                      {"actor": ""}, {"currency": "usd"}, {"scope": "read\ntrade"}):
            self.sources["bad"] = {**DECISION, **patch}
            with self.subTest(patch=patch), self.assertRaises(ValueError):
                self.ingest("bad")
        self.assertEqual(self.act("decision", {"decision_id": "policy"})["history"], [])
        self.sources["good"] = dict(DECISION, valid_from="2026-01-05T20:00:00+10:00")
        self.ingest("good")
        self.assertEqual(self.act("check_decision", CHECK, now=EARLIER)["status"], "outside_window")
        self.assertEqual(self.act("check_decision", CHECK)["status"], "applicable")
        self.sources["good"]["max_minor"] = 10
        with self.assertRaisesRegex(ValueError, "different content"):
            self.ingest("good")

    def test_changed_budget_requires_approval_for_exact_price_account_and_task_set(self):
        self.ingest("fixture/budget/1")
        self.act("record_budget", BUDGET)
        self.sources["fixture/budget/2"] = {
            **self.sources["fixture/budget/1"], "revision": 2, "issued_at": NOW, "valid_from": NOW,
            "source_sha256": "b" * 64,
            "object_version": "18030e0561f0d505e9df25e0a9733e7e699f59ea20e1f85d76ae91d6ac0b1a9c",
        }
        self.ingest("fixture/budget/2")
        self.assertEqual(self.budget()["approval"]["status"], "revision_mismatch")
        self.act("record_budget", dict(BUDGET, event_id="b2", observed_at=NOW, tasks=["job-2"],
                                       unit_price_minor=90, revision=2))
        report = self.budget()
        self.assertEqual(report["approval"]["source_ref"], "fixture/budget/2")
        self.assertEqual(report["remaining_minor"], 240)
        self.assertEqual(report["status"], "within_budget")
        self.sources["fixture/budget/3"] = {**self.sources["fixture/budget/2"], "revision": 3,
                                            "disposition": "revoke", "source_sha256": "c" * 64}
        self.ingest("fixture/budget/3")
        self.assertIsNone(self.budget()["remaining_minor"])
        self.assertEqual(self.budget()["affected_tasks"], ["job-2"])

    def test_budget_identity_and_terms_cannot_reuse_another_approval(self):
        self.ingest("fixture/budget/1")
        for change in ({"account": "acct-b"}, {"provider": "beta"}, {"subscription": "paid-api"},
                       {"limit_minor": 1001}, {"tasks": ["job-3"]}, {"currency": "AUD"}):
            with self.subTest(change=change):
                self.db.execute("SAVEPOINT observation")
                self.act("record_budget", {**BUDGET, **change})
                report = self.budget()
                self.assertEqual(report["approval"]["status"], "scope_mismatch")
                self.assertIsNone(report["remaining_minor"])
                self.db.execute("ROLLBACK TO observation")
                self.db.execute("RELEASE observation")

    def test_receipt_replays_and_conflicts(self):
        for action, payload, changed in [
                ("record_probe", PROBE, {"native_receipt": "different"}),
                ("record_budget", BUDGET, {"used_minor": 761}),
                ("record_issue", ISSUE, {"evidence": "different"})]:
            original = self.act(action, payload)
            self.assertEqual(original, self.act(action, payload, now=LATER))
            with self.assertRaises(ValueError):
                self.act(action, {**payload, **changed})
        self.assertEqual(self.db.execute("SELECT count(*) FROM control_authority_event").fetchone()[0], 3)

    def test_no_transaction_or_read_side_effects(self):
        self.ingest("fixture/user/1")
        self.ingest("fixture/budget/1", now=EARLIER)
        self.act("record_budget", BUDGET)
        self.act("record_probe", PROBE)
        with self.subTest("before receipts were recorded"):
            cutoff = "2026-01-05T09:59:59.999999Z"
            self.assertEqual(self.act("check_decision", CHECK, cutoff), {"status": "future_decision"})
            report = self.act("budget", {"resource_id": "analysis-seat"}, cutoff)
            self.assertEqual(report["status"], "future_budget")
            self.assertIsNone(report["remaining_minor"])
            self.assertEqual(report["affected_tasks"], BUDGET["tasks"])
            self.assertFalse(self.act("capabilities", {"task_id": "job-1"}, cutoff)["available"])
        with self.subTest("same instant in another time zone"):
            cutoff = "2026-01-05T11:00:00+01:00"
            self.assertEqual(self.act("check_decision", CHECK, cutoff)["status"], "applicable")
            self.assertEqual(self.act("budget", {"resource_id": "analysis-seat"}, cutoff)["remaining_minor"], 240)
            self.assertEqual(len(self.act("capabilities", {"task_id": "job-1"}, cutoff)["available"]), 1)
        authority.install(self.db)
        self.act("record_issue", ISSUE)
        self.db.execute("PRAGMA query_only=ON")
        for action, p in (("capabilities", {"task_id": "job-1"}), ("budget", {"resource_id": "analysis-seat"}),
                          ("issues", {}), ("issue", {"issue_id": "db-timeout"}),
                          ("decision", {"decision_id": "policy"}), ("check_decision", CHECK)):
            self.act(action, p)
        self.assertTrue(self.db.in_transaction)
        self.db.rollback()
        self.assertEqual(self.db.execute("SELECT count(*) FROM sqlite_master WHERE name='control_authority_event'").fetchone()[0], 0)
