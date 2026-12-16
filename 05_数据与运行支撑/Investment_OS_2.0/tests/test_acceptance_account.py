"""D00-09 host projection and D00-12 readback on isolated account evidence."""
import json
import sqlite3
import unittest
from urllib.parse import urlencode
from unittest.mock import patch

import serve
import test_acceptance_carry as carry
import test_acceptance_display_sources as display
import test_control_boot as boot
from domains.control import service
from domains.control.contracts import digest
from domains.portal import account
from domains.portal.workspace import Workspace


def inputs(db, tail="filled", *, missing=False):
    sources = carry.archived(db, tail)
    if missing:
        sources.update(prior={}, statuses={})
    old = sources["current"]["portfolio"].pop("view")
    # Do not take any results from the old display, including its target or order IDs.
    published = carry.later(7)
    config = dict(account_id="account1", config_id="config1", strategy_id="combined", mode="trial",
                  currency="USD", status="effective", budget="200.00", effective_at="2025-03-10T12:00:00Z")
    assert config == old["config"]
    target = db.execute("SELECT output_sha256 FROM quant_net_reviews WHERE request_id=?", ("run1",)).fetchone()
    pins = dict(carry.pins(sources), net=target[0], config=digest(config))
    return dict(**sources, trusted=pins, config=config, now=carry.later(9)), published


def reviewed(db, args, published):
    snap = account.build_snapshot(db, **args, published_at=published)
    pin = digest(snap)
    saved = json.loads(json.dumps(snap, sort_keys=True))
    review = account.verify_snapshot(db, **args, snapshot=saved, expected_sha256=pin, host={})
    return saved, review


def query(row):
    return Workspace(row, expected_sha256=digest(row), run_id=row["run_id"], account_id=row["account_id"],
                     permissions={"read", "export"}, now=carry.later(9), last_verified_at=carry.later(9))


class ProjectionTests(unittest.TestCase):
    def setup_sources(self, tail="filled", *, missing=False, readonly=True):
        self.db = sqlite3.connect(":memory:")
        self.addCleanup(self.db.close)
        self.args, self.published = inputs(self.db, tail, missing=missing)
        if readonly:
            self.db.execute("PRAGMA query_only=ON")
        self.original = digest(self.args)

    def build(self):
        return account.build_snapshot(self.db, **self.args, published_at=self.published)

    def test_carry_cut_and_new_partial_are_read_from_ledger(self):
        for tail, seq, cash, frozen, free in [
                ("filled", 7, "89.87", "0.00", "79.90"),
                ("open", 6, "99.89", "10.02", "79.90"),
                ("cancel", 7, "99.89", "0.00", "89.92"),
                ("old-open", 7, "99.89", "10.02", "79.90"),
                ("old-cancel", 8, "99.89", "0.00", "89.92")]:
            with self.subTest(tail=tail):
                self.setup_sources(tail)
                writes = self.db.total_changes
                snap, proof = reviewed(self.db, self.args, self.published)
                self.assertEqual((proof["business"], proof["execution_eligible"]), ("unverified", False))
                self.assertEqual(snap["event_upper_seq"], seq)
                self.assertEqual(self.original, digest(self.args))
                self.assertEqual(writes, self.db.total_changes)
                view = query(snap)
                summary, = view.query("overview")["items"]
                for row in [summary, *view.query("holdings")["items"]]:
                    self.assertEqual((row["cash"], row["frozen_cash"], row["available_cash"]), (cash, frozen, free))
                self.assertEqual(summary["holdings_count"], 2)
                count = 3 if tail in ("open", "cancel") else 4
                self.assertEqual(summary["fills_count"], count)
                self.assertEqual([f["fill_id"] for f in view.query("execution")["items"]],
                                 ["f1", "f2", "f3", "f4"][:count])
                self.assertEqual(summary["fees"], "0.13" if tail == "filled" else "0.11")
                self.assertEqual(summary["nav"], "199.87" if tail == "filled" else "199.89")
                self.assertEqual(view.export("overview"), view.query("overview"))

    def test_actual_quantity_and_target_do_not_replace_each_other(self):
        self.setup_sources("open")
        row, _ = reviewed(self.db, self.args, self.published)
        model = query(row)
        def find(page):
            return model.query(page, filters={"instrument_id": "sec2"})["items"][0]
        self.assertEqual(find("portfolio")["target_qty"], "5")
        self.assertEqual(find("holdings")["quantity"], "4")
        self.assertEqual(find("holdings")["mark"], "10.00")
        self.assertEqual(find("holdings")["cost"], "40.00")
        self.assertEqual(find("holdings")["event_seq"], 6)

    def test_report_retains_gaps_and_expired_approval_is_historical(self):
        self.setup_sources("cancel")
        model = query(self.build())
        for page in ("risk", "portfolio"):
            self.assertEqual(model.query(page)["status"], "expired")
        self.assertEqual(model.query("research")["status"], "gap")
        perf = model.query("performance")
        self.assertEqual(perf["status"], "partial")
        self.assertEqual(perf["gaps"], self.args["current"]["portfolio"]["report"]["gaps"])
        self.assertIn("market:MISSING_BENCHMARK", perf["gaps"])
        self.assertEqual(model.query("personal")["status"], "partial")
        self.assertIn("可用现金", display.render(model.query("overview")))
        self.assertIn("原风控决定（仅供回看）", display.render(model.query("risk")))

    def test_no_prior_receipt_never_attaches_the_current_decision(self):
        self.setup_sources(missing=True)
        snap, review = reviewed(self.db, self.args, self.published)
        self.assertEqual((review["status"], review["missing_prior"]), ("partial", [carry.KEY]))
        model = query(snap)
        prior = model.query("execution", record_id="f3")
        self.assertEqual(prior["status"], "partial")
        self.assertNotIn("target_id", prior["items"][0])
        self.assertIn("ORDER_DECISION_NOT_VERIFIED", prior["gaps"])

    def test_old_display_and_dropped_source_cannot_be_injected(self):
        self.setup_sources()
        p = self.args["current"]["portfolio"]
        p["view"] = {}
        with self.assertRaisesRegex(ValueError, "ACCOUNT_SOURCE_SET"):
            self.build()
        del p["view"], p["risk"]
        with self.assertRaisesRegex(ValueError, "ACCOUNT_SOURCE_SET"):
            self.build()

    def test_original_configuration_and_sources_must_be_independently_pinned(self):
        self.setup_sources()
        for key, path in [("config", self.args), ("report", self.args["current"]["portfolio"]),
                          ("sources", self.args["current"]), ("prior-run", self.args["prior"])]:
            with self.subTest(key=key), patch.dict(path[key], {"drift": True}):
                with self.assertRaisesRegex(ValueError, "UNVERIFIED_OR_REVISED"):
                    self.build()

    def test_budget_conflict_despite_consistent_config_digest(self):
        self.setup_sources()
        self.args["config"]["budget"] = "2000"
        self.args["trusted"]["config"] = digest(self.args["config"])
        with self.assertRaisesRegex(ValueError, "ACCOUNT_TIME_OR_BUDGET"):
            self.build()

    def test_no_snapshot_transaction_or_writable_read(self):
        self.setup_sources(readonly=False)
        with self.assertRaisesRegex(ValueError, "READ_ONLY_TRANSACTION_REQUIRED"):
            self.build()
        self.db.commit()
        self.db.execute("PRAGMA query_only=ON")
        with self.assertRaisesRegex(ValueError, "READ_ONLY_TRANSACTION_REQUIRED"):
            self.build()

    def test_unavailable_or_changed_net_review_never_reconstructed(self):
        self.setup_sources(readonly=False)
        self.db.execute("CREATE TEMP TABLE quant_net_origins AS SELECT * FROM main.quant_net_origins")
        self.db.execute("DELETE FROM main.quant_net_origins WHERE request_id='run1'")
        self.db.execute("PRAGMA query_only=ON")
        writes = self.db.total_changes
        with self.assertRaisesRegex(ValueError, "NO_NET_ORIGIN"):
            self.build()
        self.assertEqual(self.db.total_changes, writes)
        self.setup_sources(readonly=False)
        self.db.execute("CREATE TEMP TABLE quant_net_reviews AS SELECT * FROM main.quant_net_reviews")
        self.db.execute("UPDATE main.quant_net_reviews SET payload='{}' WHERE request_id='run1'")
        self.db.execute("PRAGMA query_only=ON")
        with self.assertRaisesRegex(ValueError, "NET_RECEIPT_CONFLICT"):
            self.build()
        self.db.execute("PRAGMA query_only=OFF")
        self.db.execute("DELETE FROM main.quant_net_reviews WHERE request_id='run1'")
        self.db.execute("PRAGMA query_only=ON")
        with self.assertRaisesRegex(ValueError, "NO_NET_RECEIPT"):
            self.build()

    def test_mutated_cash_or_page_omissions_fail_even_after_rehash(self):
        self.setup_sources()
        for page in ("overview", "holdings", "risk", "portfolio", "performance", "execution"):
            snap = self.build()
            if page == "overview":
                snap["pages"][page][0]["available_cash"] = "9999.00"
            else:
                del snap["pages"][page]
            with self.subTest(page=page), self.assertRaisesRegex(ValueError, "ACCOUNT_DISPLAY_CONFLICT"):
                account.verify_snapshot(self.db, **self.args, snapshot=snap, expected_sha256=digest(snap), host={})

    def test_publication_not_before_report_or_after_readback(self):
        self.setup_sources()
        for minute in (5, 10):
            self.published = carry.later(minute)
            with self.assertRaisesRegex(ValueError, "ACCOUNT_TIME_OR_BUDGET"):
                self.build()

    def test_different_journal_after_snapshot_must_fail_review(self):
        self.setup_sources()
        snap = self.build()
        self.db.execute("PRAGMA query_only=OFF")
        self.db.execute("DELETE FROM quant_targets")
        self.db.execute("PRAGMA query_only=ON")
        with self.assertRaises(ValueError):
            account.verify_snapshot(self.db, **self.args, snapshot=snap, expected_sha256=digest(snap), host={})

    def test_independent_ledger_check_detects_a_frozen_or_available_cash_swap(self):
        self.setup_sources("open")
        snap = self.build()
        for page, field in (("holdings", "available_cash"), ("overview", "available_cash"),
                            ("overview", "frozen_cash"), ("overview", "settled_cash")):
            with self.subTest(page=page, field=field):
                row = snap["pages"][page][0]
                with patch.dict(row, {field: "0.00"}), self.assertRaisesRegex(ValueError, "DISPLAY_CONFLICT"):
                    current = dict(self.args["current"])
                    current["portfolio"] = dict(current["portfolio"], view=snap)
                    carry.read(self.db, dict(current=current, prior=self.args["prior"], statuses=self.args["statuses"]))

    def test_extending_an_expired_risk_or_target_is_detected_outside_the_builder(self):
        self.setup_sources()
        for page in ("portfolio", "risk"):
            with self.subTest(page=page), self.assertRaisesRegex(ValueError, "DISPLAY_VALIDITY"):
                snap = self.build()
                snap["pages"][page][0]["valid_until"] = "2099-01-01T00:00:00Z"
                source = dict(self.args["current"])
                source["portfolio"] = dict(source["portfolio"], view=snap)
                carry.read(self.db, dict(current=source, prior=self.args["prior"], statuses=self.args["statuses"]))


def register(state, row, review, verified, *, omit_review=False, input_override=None):
    """Test-only host. No registration path is exposed to the web application."""
    serve.main(["--initialize", "--state-dir", str(state)])
    pin = digest(row)
    params = dict(run_id=row["run_id"], account_id=row["account_id"])
    access = dict(params, permissions=["read", "export"], snapshot_sha256=pin, last_verified_at=verified,
                  effective_at=row["published_at"], expires_at="2099-01-01T00:00:00Z", status="active")
    files = {"portal.snapshot": row, "portal.access": access}
    if not omit_review:
        files[account.REVIEW] = review
    for value in files.values():
        with (state / ("portal-" + digest(value) + ".json")).open("x") as f:
            json.dump(value, f, sort_keys=True)
    refs = {"ledger": row["source_ledger_sha256"], account.SOURCE: input_override or row["account_sources_sha256"]}
    task = dict(task_id="account-fixture", category="test", business_key="account-review",
                goal="Isolated account snapshot", scope=row["scope"], input_refs=list(refs),
                input_sha256=digest(refs), config_sha256=row["config_sha256"], config_version=row["config_id"])
    service.dispatch("tasks.submit", task, write=True, state=state)
    manifest = dict(schema_version="1.0.0", run_id=row["run_id"], task_id=task["task_id"], as_of=verified,
                    scope=row["scope"], component="Portal", source_ref="fixture", code_version="1.0",
                    sample_window=[row["started_at"], row["valuation_at_utc"]], command=["review"],
                    config=dict(version=row["config_id"], digest=row["config_sha256"]),
                    ledger=dict(ledger_id=row["ledger_id"], digest=row["ledger_snapshot_sha256"],
                                event_upper_seq=row["event_upper_seq"]), feedback_ids=[], exit_code=0,
                    evidence_ref="isolated", inputs=refs, environment={"test": "only"},
                    artifacts={key: digest(value) for key, value in files.items()})
    service.dispatch("contracts.record_run", manifest, write=True, state=state)
    return pin, params


class AccountRoutes(unittest.TestCase):
    setUp = boot.IsolatedBoot.setUp
    boot = boot.IsolatedBoot.boot

    def create(self, *, tail="open", missing=False, edits=None, **options):
        db = sqlite3.connect(":memory:")
        try:
            args, published = inputs(db, tail, missing=missing)
            db.execute("PRAGMA query_only=ON")
            row, proof = reviewed(db, args, published)
        finally:
            db.close()
        proof.update(edits or {})
        self.review_path = self.state / ("portal-" + digest(proof) + ".json")
        self.pin, self.query = register(self.state, row, proof, args["now"], **options)

    def path(self, **options):
        return "/api/workspace?" + urlencode(dict(self.query, **options))

    def test_reopen_after_database_closed_does_not_rerun_research(self):
        self.create()
        def inspect(request):
            def get(**params):
                code, body = request(self.path(**params))
                self.assertEqual(code, 200, body)
                return json.loads(body)
            all_pages = get(export=1, snapshot_sha256=self.pin)["pages"]
            self.assertEqual(len(all_pages), 15)
            for page, values in all_pages.items():
                self.assertEqual(get(page=page), values)
                self.assertTrue(values["read_only"])
            self.assertEqual(all_pages["overview"]["items"][0]["available_cash"], "79.90")
            self.assertEqual(all_pages["risk"]["status"], "expired")
            self.assertEqual(all_pages["holdings"]["items"][1]["quantity"], "4")
            self.assertEqual(all_pages["performance"]["status"], "partial")
            self.assertEqual(request(self.path(), "POST")[0], 405)
        with patch.object(account, "build_snapshot", side_effect=AssertionError("unexpected rebuild")), \
             patch.object(account, "verify_snapshot", side_effect=AssertionError("unexpected recheck")):
            self.boot(inspect)

    def test_absent_review_binding_does_not_fall_back_to_legacy(self):
        self.create(omit_review=True)
        self.boot(lambda request: self.assertEqual(request(self.path())[0], 409))

    def test_inconsistent_source_refused_even_if_snapshot_is_pinned(self):
        self.create(input_override="b" * 64)
        self.boot(lambda request: self.assertEqual(request(self.path())[0], 409))

    def test_late_review_rejected(self):
        self.create(edits=dict(checked_at=carry.later(10)))
        self.boot(lambda request: self.assertEqual(request(self.path())[0], 409))

    def test_review_cannot_elevate_a_snapshot_into_a_trading_approval(self):
        self.create(edits=dict(execution_eligible=True))
        self.boot(lambda request: self.assertEqual(request(self.path())[0], 409))

    def test_missing_or_overwritten_review_never_returns_cached_success(self):
        self.create()
        self.review_path.write_text("{}")
        self.boot(lambda request: self.assertEqual(request(self.path())[0], 409))
        self.review_path.unlink()
        self.boot(lambda request: self.assertEqual(request(self.path())[0], 503))

    def test_partial_prior_remains_visible_on_export(self):
        self.create(missing=True)
        def inspect(request):
            url = self.path(page="execution", export=1, snapshot_sha256=self.pin, record_id="f3")
            code, body = request(url)
            self.assertEqual(code, 200, body)
            self.assertEqual(json.loads(body)["status"], "partial")
            self.assertNotIn("target_id", json.loads(body)["items"][0])
        self.boot(inspect)
