import sqlite3
import unittest
from dataclasses import replace

from domains.control import tasks
from domains.data_support import triggers as t

NOW = "2026-01-30T22:00:00Z"
CLOSE = ("2026-01-30T16:00:00-05:00", "2026-02-02T16:00:00-05:00")
RULE = t.Rule("example", "r1", "2026-01-01T00:00:00Z", "2027-01-01T00:00:00Z",
              ("source",), ("fixture",), ("daily", "weekly", "monthly", "critical"), "XNAS-fixture")
EVENT = dict(source="source", security_id="fixture", event_id="2026-01-30", kind="daily", revision=1,
             finding="opportunity", evidence_sha256="e" * 64, available_at=CLOSE[0],
             prior_judgment=None, open_targets=[], filled=[])


class TriggerTests(unittest.TestCase):
    def setUp(self):
        self.db = sqlite3.connect(":memory:")
        self.addCleanup(self.db.close)
        self.db.row_factory = sqlite3.Row
        self.db.execute("BEGIN IMMEDIATE")
        t.install(self.db)
        self.receipts = {}

    def register(self, event=EVENT, rule=RULE, **opts):
        params = dict(now=NOW, source_online=True, budget_status="within_budget",
                      close_pair=CLOSE, ready_at=CLOSE[0])
        return t.register(self.db, rule, event, **(params | opts))

    def observe(self, plan, step, status="confirmed", ref=None):
        ref = ref or step + "." + plan
        self.receipts[ref] = dict(plan_id=plan, step=step, outcome=status, at=NOW)
        return t.observe(self.db, plan, ref, verifier=self.receipts.get, now=NOW)

    def test_AUTO_01_ok(self):
        result = self.register()
        self.assertEqual((result["decision"], result["issues"], result["next_step"]), ("research", [], "discover"))
        task = tasks.handle(self.db, "status", {"task_id": result["plan_id"]}, now=NOW)
        self.assertEqual(task["status"], "paused")
        self.assertFalse(result["scheduled"])
        for stage in ("discover", "review", "portal"):
            result = self.observe(result["plan_id"], stage)
        self.assertEqual([v["step"] for v in result["history"]], result["steps"])
        self.assertEqual(self.register(), result)

    def test_AUTO_01_error(self):
        self.assertEqual(self.register(source_online=False)["status"], "observation_interrupted")
        self.assertEqual(self.register(budget_status="unknown")["status"], "budget_hold")
        self.assertEqual(self.register(ready_at=None)["status"], "data_pending")
        self.assertEqual(self.db.execute("SELECT count(*) FROM control_tasks").fetchone()[0], 0)
        original = self.register(dict(EVENT, finding="conflict"))
        self.assertEqual(original["decision"], "uncertain")
        self.assertEqual(original["issues"], ["evidence_conflict"])
        changed = self.register(dict(EVENT, revision=2, finding="invalidated", prior_judgment="card",
                                     open_targets=["unfilled"], filled=["ledger"]))
        self.assertEqual(changed["decision"], "withdraw")
        self.assertEqual(changed["cancel_targets"], ["unfilled"])
        self.assertEqual(changed["review_fills"], ["ledger"])
        self.assertEqual(changed["event"]["prior_judgment"], "card")
        self.assertEqual(t.status(self.db, original["plan_id"])["superseded_by"], changed["plan_id"])
        with self.assertRaises(ValueError):
            self.observe(original["plan_id"], "discover")

    def test_AUTO_01_acceptance(self):
        for kind in ("daily", "weekly", "critical", "monthly"):
            event = dict(EVENT, kind=kind)
            p = self.register(event)["plan_id"]
            self.assertEqual(self.register(event)["plan_id"], p)
            self.observe(p, "discover")
            self.observe(p, "review")
            unknown = self.observe(p, "portal", "unknown", "lost." + p)
            self.assertIsNone(unknown["next_step"])
            self.assertEqual(self.register(event)["status"], "query_original")
            state = self.observe(p, "portal", "not_applied", "lookup." + p)
            self.assertEqual(state["next_step"], "portal")
            result = self.observe(p, "portal")
            self.assertEqual(result["status"], "confirmed")
            self.assertEqual(result, self.observe(p, "portal"))
            with self.assertRaises(ValueError):
                self.observe(p, "portal", ref="again." + p)
        self.assertEqual(self.db.execute("SELECT count(*) FROM control_tasks").fetchone()[0], 4)

    def test_reject_future_and_policy_drift(self):
        self.assertEqual(self.register(now="2026-01-30T20:59:59Z")["status"], "data_pending")
        early = dict(EVENT, kind="weekly", event_id="2026-01-29")
        self.assertEqual(self.register(early, close_pair=("2026-01-29T21:00:00Z", CLOSE[0]))["status"], "not_due")
        self.assertEqual(self.register(now=RULE.valid_to)["status"], "inactive")
        with self.assertRaises(PermissionError):
            self.register(rule=replace(RULE, channel="external"))
        with self.assertRaises(PermissionError):
            self.register(dict(EVENT, source="other"))
        self.register()
        with self.assertRaisesRegex(ValueError, "drift"):
            self.register(dict(EVENT, finding="review"))

    def test_calendar_version_gap_and_weekend_across_dst(self):
        from test_support_universe import CALENDAR
        event = dict(EVENT, event_id="2026-03-06", kind="weekly")
        rule = replace(RULE, calendar=CALENDAR["version"])
        args = dict(now="2026-03-06T21:05:00Z", source_online=True, budget_status="within_budget",
                    ready_at="2026-03-06T21:04:00Z", calendars=[CALENDAR])
        denied = t.register_session(self.db, rule, event, market="XNAS", **args)
        self.assertEqual(denied["status"], "calendar_pending")
        invalid = dict(args, calendars=[dict(CALENDAR, closed_dates=[])])
        self.assertEqual(t.register_session(self.db, rule, event, market="XNYS", **invalid)["status"],
                         "calendar_pending")
        self.assertEqual(self.db.execute("SELECT count(*) FROM control_tasks").fetchone()[0], 0)
        result = t.register_session(self.db, rule, event, market="XNYS", **args)
        self.assertFalse(result["scheduled"])
        self.assertEqual(result["status"], "pending")
        self.assertEqual(t.register_session(self.db, rule, event, market="XNYS", **args), result)

    def test_changed_plan_identity_is_rejected(self):
        plan = self.register()["plan_id"]
        self.db.execute("UPDATE support_plans SET revision=17")
        with self.assertRaisesRegex(ValueError, "identity drift"):
            t.status(self.db, plan)

    def test_unknown_application_requires_original_proof(self):
        p = self.register()["plan_id"]
        with self.assertRaises(PermissionError):
            t.observe(self.db, p, "invented", verifier=lambda _: None, now=NOW)
        with self.assertRaises(ValueError):
            self.observe(p, "review")
        self.observe(p, "discover", "unknown", "ref")
        with self.assertRaisesRegex(ValueError, "receipt drift"):
            self.observe(p, "discover", "confirmed", "ref")
        self.assertEqual(t.status(self.db, p)["status"], "query_original")


class TriggerClockTests(unittest.TestCase):
    later = "2026-01-30T22:31:00Z"
    last = "2026-01-30T22:40:00Z"

    def setUp(self):
        self.db = sqlite3.connect(":memory:")
        self.addCleanup(self.db.close)
        self.db.row_factory = sqlite3.Row
        self.db.execute("BEGIN IMMEDIATE")
        t.install(self.db)

    def register(self, now=NOW, **event):
        return t.register(self.db, RULE, dict(EVENT, **event), now=now, close_pair=CLOSE, source_online=True,
                          budget_status="within_budget", ready_at=CLOSE[0])

    def record(self, plan, now, *, ref="one", at=NOW, step="discover", outcome="confirmed"):
        reply = dict(plan_id=plan, step=step, at=at, outcome=outcome)
        return t.observe(self.db, plan, ref, verifier={ref: reply}.get, now=now)

    def test_no_early_readback(self):
        plan = self.register()["plan_id"]
        self.record(plan, self.later, at=self.later)
        with self.assertRaisesRegex(ValueError, "future"):
            self.register()
        self.assertEqual(self.register(self.later)["next_step"], "review")

    def test_late_arriving_evidence_cannot_be_backdated(self):
        plan = self.register()["plan_id"]
        self.record(plan, self.later)
        with self.assertRaisesRegex(ValueError, "future"):
            self.register()
        self.assertEqual(self.register(self.later)["history"][0]["recorded_at"],
                         tasks._stamp(self.later))

    def test_cannot_observe_before_first_receipt_arrives(self):
        plan = self.register()["plan_id"]
        self.record(plan, self.later)
        with self.assertRaisesRegex(ValueError, "future"):
            self.record(plan, NOW, ref="two", step="review")
        self.assertEqual(len(t.status(self.db, plan)["history"]), 1)

    def test_same_reference_must_also_respect_receive_time(self):
        plan = self.register()["plan_id"]
        current = self.record(plan, self.later)
        with self.assertRaisesRegex(ValueError, "future"):
            self.record(plan, NOW)
        self.assertEqual(self.record(plan, self.last), current)

    def test_earlier_retry_must_not_see_a_newer_plan(self):
        self.register()
        newer = self.register(self.later, revision=2)
        with self.assertRaisesRegex(ValueError, "future"):
            self.register()
        self.assertEqual(self.register(self.later)["superseded_by"], newer["plan_id"])

    def test_newer_revision_cannot_precede_previous_receipt(self):
        plan = self.register()["plan_id"]
        self.record(plan, self.later)
        with self.assertRaisesRegex(ValueError, "future"):
            self.register(revision=2)
        self.assertEqual(self.db.execute("SELECT COUNT(*) FROM control_tasks").fetchone()[0], 1)

    def test_initial_registration_timestamp_is_binding(self):
        self.register(self.later)
        with self.assertRaisesRegex(ValueError, "future"):
            self.register()

    def test_unrelated_family_does_not_block(self):
        self.register(self.later)
        other = self.register(event_id="other", kind="critical")
        self.assertFalse(other["scheduled"])
        self.assertEqual(other["scope"], "review_only")

    def test_do_not_resend_after_unknown_and_delayed_confirmation(self):
        plan = self.register()["plan_id"]
        unknown = self.record(plan, self.later, outcome="unknown")
        self.assertIsNone(unknown["next_step"])
        confirmed = self.record(plan, self.last, ref="lookup")
        self.assertEqual(confirmed["next_step"], "review")
        with self.assertRaisesRegex(ValueError, "future"):
            self.register(self.later)
        self.assertEqual(self.register(self.last), confirmed)

    def test_recorded_time_tampering_is_detected(self):
        plan = self.register()["plan_id"]
        self.record(plan, self.later)
        self.db.execute("UPDATE support_receipts SET recorded_at=?", (tasks._stamp(NOW),))
        with self.assertRaisesRegex(ValueError, "receipt drift"):
            self.register()

    def test_preexisting_receipt_without_known_receive_time(self):
        plan = self.register()["plan_id"]
        self.db.execute("DROP TABLE support_receipts")
        self.db.execute("""CREATE TABLE support_receipts(
           receipt_id TEXT PRIMARY KEY, plan TEXT NOT NULL REFERENCES support_plans(id),
           step TEXT NOT NULL, outcome TEXT NOT NULL, at TEXT NOT NULL, digest TEXT NOT NULL)""")
        at = tasks._stamp(NOW)
        old = [plan, "old", "discover", "confirmed", at]
        self.db.execute("INSERT INTO support_receipts VALUES(?,?,?,?,?,?)",
                        ("old", plan, *old[2:], t._hash(old)))
        t.install(self.db)
        t.install(self.db)
        self.assertEqual(t.status(self.db, plan)["history"][0]["receipt_id"], "old")
        with self.assertRaisesRegex(ValueError, "unknown receipt time"):
            self.register(self.last)


class ReviewBridgeTests(unittest.TestCase):
    """Test-only control database, verified fixtures and no background jobs."""
    def setUp(self):
        from domains.control import authority
        self.authority = authority
        self.db = sqlite3.connect(":memory:")
        self.addCleanup(self.db.close)
        self.db.row_factory = sqlite3.Row
        self.db.execute("BEGIN IMMEDIATE")
        t.install(self.db)
        authority.install(self.db)
        self.start = "2024-12-01T00:00:00Z"
        self.end = "2027-01-01T00:00:00Z"
        self.clock = "2026-11-06T22:00:00Z"
        self.reads = []
        self.options = {}
        self.budget = dict(resource_id="local", provider="fixture", account="analyst",
                           subscription="offline", version="1", currency="USD", limit_minor=0,
                           used_minor=0, unit_price_minor=0, billing_receipt="usage:1",
                           tasks=["check"], quota_state="available", event_id="budget-1",
                           decision_id="cap", revision=1, observed_at=self.start)
        self.decision("cap", "budget.configure", "local", authority.budget_terms_digest(self.budget))
        authority.handle(self.db, "record_budget", self.budget, now=self.start)

    def decision(self, key, action, obj, version, **changes):
        row = dict(decision_id=key, actor="fixture-owner", subject="analyst", revision=1, object_id=obj,
                   object_version=version, scope=action, currency="USD", max_minor=0,
                   issued_at=self.start, valid_from=self.start, expires_at=self.end,
                   source_sha256="4"*64, disposition="grant")
        row.update(changes)
        ref = key + ":" + str(row["revision"])
        self.authority.import_verified_decision(self.db, ref, now=row["issued_at"], verifier={ref: row}.get)

    def setup_source(self, source, subject, key, when, data, **changes):
        from domains.control.contracts import digest
        self.data = data
        self.rule = t.Rule("long", "1", self.start, self.end, (source,), (subject,),
                           ("critical", "daily", "weekly"), "XNAS-v1")
        self.request = dict(source=source, security_id=subject, object_id=key, revision=1, kind="critical",
                            as_of=when, ready_at=when, sha256=digest(data), account="analyst",
                            provider="fixture", task_id="check", resource_id="local")
        self.request.update(changes)
        self.grant()

    def grant(self, name="plan", **changes):
        from domains.control.contracts import digest
        self.auth = name
        self.version = digest([t._config(self.rule), self.request])
        self.decision(name, "review.plan", self.request["object_id"], self.version, **changes)

    def load(self, ref):
        self.reads.append(ref)
        return self.data

    def dispatch(self, **overrides):
        params = dict(now=self.clock, online=True, load=self.load, decision_id=self.auth, revision=1)
        result = t.review_trigger(self.db, self.rule, self.request, **(params | self.options | overrides))
        for row in self.db.execute("SELECT state FROM control_tasks"):
            self.assertEqual(row[0], "paused")
        return result

    def empty(self):
        for table in ("control_tasks", "support_plans", "support_receipts"):
            self.assertEqual(self.db.execute("SELECT count(*) FROM " + table).fetchone()[0], 0)

    def ledger(self, **changes):
        import test_execution_ledger as fx
        start, rows = fx.opening(), [fx.order(), fx.fill()]
        statement = dict(fx.statement(), **changes)
        data = dict(opening=start, events=rows, authority=statement, marks=[fx.quote()],
                    snapshot=fx.cut(start, rows))
        self.setup_source("X11", "account1", "statement:1", fx.at(12), data)

    def fault(self):
        import test_execution_exposure as fx
        self.setup_source("R09", "account1", "monitor", fx.NOW,
                          dict(health=fx.health(unknown_order_ids=["order-1"]), account=fx.book()))

    def test_unknown_order_only_requests_review(self):
        self.fault()
        state = self.dispatch()
        self.assertEqual(state["decision"], "uncertain")
        self.assertEqual(state["summary"]["issues"], ["QUERY_ORIGINAL_ORDER"])
        self.assertFalse(state["scheduled"])
        self.assertNotIn("order-1", str(state))
        self.assertEqual(state, self.dispatch())
        self.assertEqual(self.db.execute("SELECT count(*) FROM control_tasks").fetchone()[0], 1)

    def test_reconciled_is_not_authority_to_trade(self):
        self.ledger()
        state = self.dispatch()
        self.assertEqual((state["summary"]["status"], state["decision"]), ("reconciled", "reassess"))
        self.assertEqual(state["scope"], "review_only")
        self.assertNotIn("cash_cents", str(state))

    def test_statement_disagreement(self):
        self.ledger(cash_cents=95800, positions={"perm-001": 5})
        state = self.dispatch()
        self.assertEqual((state["summary"]["differences"], state["decision"]), (2, "uncertain"))

    def test_missing_labels_remain_explicit(self):
        import test_quant_evaluation as fx
        batch = fx.fx.batch()
        self.setup_source("F03-07", "A", batch["batch_id"], fx.NOW, dict(batch=batch))
        state = self.dispatch()
        self.assertEqual(state["summary"]["disposition"], "not_established")
        self.assertEqual(state["summary"]["scored"], 4)
        self.assertEqual(state["decision"], "uncertain")
        self.assertNotIn("rows", str(state))

    def target(self, **edits):
        import test_quant_targets as fx
        expected = fx.request()
        packet = fx.targets.build(expected)
        rows = fx.records(packet)
        rows.update(edits)
        self.setup_source("S04-14", "A", expected["decision_id"], fx.clock(2),
                          dict(packet=packet, expected=expected, records={"A": rows}))

    def test_partial_fill_reports_actual_and_unfilled(self):
        self.target()
        report = self.dispatch()
        self.assertEqual(report["summary"], dict(complete=True, actual=4, unfilled=6))
        self.assertFalse(report["scheduled"])
        self.assertFalse(report["cancel_targets"])

    def test_missing_fill_never_assumes_target(self):
        self.target(fills=None)
        report = self.dispatch()
        self.assertEqual(report["summary"], dict(complete=False, actual=None, unfilled=None))
        self.assertEqual(report["decision"], "uncertain")

    def test_future_book_not_visible(self):
        self.target()
        self.data["records"]["A"]["book"]["as_of"] = self.clock
        from domains.control.contracts import digest
        self.request["sha256"] = digest(self.data)
        self.grant("future")
        with self.assertRaisesRegex(ValueError, "future"):
            self.dispatch()
        self.empty()

    def returns(self):
        import test_performance_returns as fx
        series = fx.series(10000, 11000, 9900)
        self.setup_source("S07-06", series["account_id"], series["run_id"], fx.at(22),
                          dict(series=series, convention=fx.convention(series)))

    def test_geometric_performance_only_in_review(self):
        self.returns()
        report = self.dispatch()
        self.assertEqual(report["summary"], dict(periods=2, cumulative_net_return="-0.01"))
        self.assertEqual(report["scope"], "review_only")

    def filing(self):
        import test_investment_intake as fx
        self.grants = {"a": fx.source()}
        self.intake = fx.build_intake(self.db, self.grants)
        self.intake.freeze("a", fx.PAGE)
        event, = self.intake.verified_events(fx.CLOSE, security_id="sec-01")
        self.setup_source("S02-02", "sec-01", event["family_id"], fx.CLOSE,
                          dict(event_id=event["event_id"], revision_id=event["revision_id"]))
        self.options["intake"] = self.intake

    def test_duplicate_announcements_one_opportunity(self):
        import test_investment_intake as fx
        self.filing()
        first = self.dispatch()
        self.grants["mirror"] = fx.source("mirror", source_id="news", announcement_id="feed-5")
        self.intake.freeze("mirror", fx.PAGE)
        self.assertEqual(self.dispatch(), first)
        self.assertEqual(first["decision"], "research")
        self.assertNotIn("净利润", str(first))
        self.assertEqual(self.db.execute("SELECT count(*) FROM control_tasks").fetchone()[0], 1)

    def test_withdrawn_filing_permission(self):
        self.filing()
        self.grants.clear()
        with self.assertRaises(PermissionError):
            self.dispatch()
        self.empty()

    def watch(self, **changes):
        import test_investment_judgment as fx
        fx.j.install(self.db)
        req, docs, policy, terms = fx.example()
        fx.j.publish(self.db, req, resolve=docs.get, policy=policy, terms=terms, version=1,
                     published_at=fx.VISIBLE, received_at=fx.VISIBLE, effective_at=fx.FORMED)
        self.setup_source("S02-16", "S", "j", fx.LATER,
                          dict(version=1, triggers=["revision"], links=[]), **changes)

    def test_watch_reassessment_from_original(self):
        self.watch()
        self.assertEqual(self.dispatch()["summary"]["status"], "reassess")
        self.assertEqual(self.dispatch()["event"]["prior_judgment"], "j")

    def test_failure_after_watch_rolls_back(self):
        self.watch(kind="daily")
        with self.assertRaises(ValueError):
            self.dispatch()
        self.assertEqual(self.db.execute("SELECT count(*) FROM inv_judgment_watch").fetchone()[0], 0)
        self.empty()

    def test_prevent_unauthorized_reuse_after_revocation(self):
        self.fault()
        self.dispatch()
        self.grant("plan", disposition="revoke", revision=2)
        for revision in (1, 2):
            with self.assertRaises(PermissionError):
                self.dispatch(revision=revision)
        self.assertEqual(self.reads, ["monitor"])

    def test_wrong_scope_cannot_generate_plan(self):
        self.fault()
        self.grant("other", scope="research.read")
        with self.assertRaises(PermissionError):
            self.dispatch()
        self.assertFalse(self.reads)
        self.empty()

    def test_binding_includes_rule_and_revision(self):
        self.ledger()
        self.rule = replace(self.rule, version="r2")
        with self.assertRaises(PermissionError):
            self.dispatch()
        self.rule = replace(self.rule, version="1")
        self.request.update(revision=2)
        with self.assertRaises(PermissionError):
            self.dispatch()
        self.assertFalse(self.reads)
        self.empty()

    def test_offline_even_when_permitted(self):
        self.fault()
        self.assertEqual(self.dispatch(online=False)["status"], "observation_interrupted")
        self.assertFalse(self.reads)
        self.empty()

    def test_budget_hold_prevents_read(self):
        self.ledger()
        self.authority.handle(self.db, "record_budget", dict(self.budget, quota_state="exhausted",
                              observed_at=NOW, event_id="budget-2"), now=NOW)
        self.assertEqual(self.dispatch()["status"], "budget_hold")
        self.assertFalse(self.reads)
        self.empty()

    def test_budget_exhausted_during_read_rolls_back_plan(self):
        self.ledger()
        def changed(key):
            self.authority.handle(self.db, "record_budget", dict(self.budget, quota_state="exhausted",
                                  observed_at=NOW, event_id="budget-2"), now=NOW)
            return self.load(key)
        self.assertEqual(self.dispatch(load=changed)["status"], "budget_hold")
        self.assertEqual(self.dispatch()["status"], "budget_hold")
        self.empty()

    def test_authorized_body_cannot_be_replaced(self):
        self.ledger()
        self.data["authority"]["cash_cents"] += 1
        with self.assertRaisesRegex(ValueError, "digest"):
            self.dispatch()
        self.empty()

    def test_unrelated_subject_rejected_even_with_decision(self):
        self.fault()
        self.request["security_id"] = "account2"
        self.rule = replace(self.rule, securities=("account2",))
        self.grant("unrelated")
        with self.assertRaisesRegex(ValueError, "scope"):
            self.dispatch()
        self.empty()

    def test_not_ready_no_read(self):
        self.fault()
        self.request["ready_at"] = "2026-12-01T00:00:00Z"
        self.grant("pending")
        self.assertEqual(self.dispatch()["status"], "data_pending")
        self.assertFalse(self.reads)
        self.empty()

    def stores(self):
        import tempfile
        from pathlib import Path
        from domains.data_support import storage
        storage.guard.require_external_output(storage.TEMP)
        root = Path(self.enterContext(tempfile.TemporaryDirectory(dir=storage.TEMP, prefix="restore-trigger-")))
        home = storage.IsolatedStore(root / "original")
        target = storage.IsolatedStore(root / "recover")
        ref = home.publish(self.request["object_id"], "1", self.request["sha256"], self.data, writer="analyst")
        return home, home.backup(ref), target

    def test_restored_input_same_plan(self):
        self.returns()
        recovery = self.stores()
        fresh = self.dispatch()
        self.assertEqual(self.dispatch(recovery=recovery), fresh)
        self.assertEqual(self.dispatch(recovery=recovery), fresh)
        self.assertEqual(len(self.reads), 1)
        self.assertEqual(self.db.execute("SELECT count(*) FROM control_tasks").fetchone()[0], 1)

    def test_reject_changed_backup_index(self):
        self.fault()
        home, index, target = self.stores()
        with self.assertRaises(ValueError):
            self.dispatch(recovery=(home, dict(index, sha256="a"*64), target))
        self.empty()
        self.assertFalse(self.reads)

    def test_withdrawal_identifies_open_and_filled_without_execution(self):
        from domains.control.contracts import digest
        import test_investment_judgment as fx
        self.watch()
        prior = self.dispatch()
        fx.j.withdraw(self.db, "j", previous_version=1, reason="retraction", published_at=fx.EXIT,
                      received_at=fx.EXIT, effective_at=fx.EXIT)
        links = [dict(judgment_id="j", version=1, id=kind, type=kind)
                 for kind in ("pending", "target", "filled")]
        self.data = dict(version=2, links=links, triggers=["revision"])
        self.request.update(as_of=fx.EXIT, ready_at=fx.EXIT, revision=2, sha256=digest(self.data))
        self.grant("withdraw")
        review = self.dispatch()
        self.assertEqual(review["decision"], "withdraw")
        self.assertEqual(review["cancel_targets"], ["pending", "target"])
        self.assertEqual(review["review_fills"], ["filled"])
        self.assertEqual(t.status(self.db, prior["plan_id"])["superseded_by"], review["plan_id"])

    def test_calendar_hold_rolls_back_and_friday_close_generates_one_plan(self):
        from test_support_universe import CALENDAR
        self.watch(kind="weekly")
        self.rule = replace(self.rule, calendar=CALENDAR["version"])
        self.grant("weekly")
        self.assertEqual(self.dispatch(calendars=[CALENDAR], market="XNAS")["status"], "calendar_pending")
        self.assertEqual(self.db.execute("SELECT count(*) FROM inv_judgment_watch").fetchone()[0], 0)
        report = self.dispatch(calendars=[CALENDAR], market="XNYS")
        self.assertFalse(report["scheduled"])
        self.assertEqual(report["event"]["event_id"], "2026-03-06")
        self.assertEqual(self.dispatch(calendars=[CALENDAR], market="XNYS"), report)

    def test_invalid_source_refused_before_resolver(self):
        self.fault()
        self.request.update(source="new")
        self.rule = replace(self.rule, sources=("new",))
        self.grant("new")
        with self.assertRaises(ValueError):
            self.dispatch()
        self.assertFalse(self.reads)
        self.empty()

    def test_score_evidence_and_label_gaps_are_not_treated_as_passed(self):
        import test_quant_evaluation as fx
        batch = fx.fx.batch()
        evidence = [fx.proof(batch, "calculation", scored_ids=list(fx.fx.IDS), independent_ref="check")]
        self.setup_source("F03-07", "A", batch["batch_id"], fx.NOW, dict(batch=batch, evidence=evidence))
        observed = self.dispatch()["summary"]
        self.assertEqual(observed["label_gaps"], 4)
        self.assertEqual(observed["checks"]["calculation"], "pass")
        self.assertEqual(observed["checks"]["adoption"], "unverified")

    def test_paid_source_never_called(self):
        self.fault()
        changed = dict(self.budget, limit_minor=50, unit_price_minor=1, decision_id="paid",
                       observed_at=NOW, event_id="usage-paid")
        self.decision("paid", "budget.configure", "local", self.authority.budget_terms_digest(changed),
                      max_minor=50)
        self.authority.handle(self.db, "record_budget", changed, now=NOW)
        with self.assertRaisesRegex(PermissionError, "paid"):
            self.dispatch()
        self.assertFalse(self.reads)
        self.empty()
