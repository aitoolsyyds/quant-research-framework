"""01 → 02 → read-only Portal. Fictional judgments and actual receipt journals only."""
import json
import unittest
from unittest.mock import patch

import test_acceptance_origin as origin
import test_portal_routes as routes
from test_acceptance_display_sources import render
from test_portal_workspace import original, correction
from domains.control.contracts import _time, digest
from domains.investment import judgment, service
from domains.portal.research import research_pages
from domains.portal.workspace import Workspace

time = origin.time


def fixture(h, route="joint"):
    data = origin.prepare(h, route)
    sources = {"value": {k: data[k] for k in ("proposal", "references", "receipt")}}
    plan = data["proposal"]["inputs"]["plan"]
    binding = {k: plan[k] for k in ("run_id", "account_id", "config_id", "currency", "mode", "strategy_id")}
    binding["started_at"] = plan["as_of"]
    return data, dict(sources=sources, binding=binding, host=h.host, now=origin.AUCTION,
                      expected_sha256=digest(sources))


def publish(h, args):
    # Only the isolated envelope and config are fixtures. Neither page comes from a template.
    view = original()
    b = args["binding"]
    config = {k: b[k] for k in ("account_id", "config_id", "currency", "strategy_id", "mode")}
    config.update(status="effective", effective_at=origin.ISSUE, budget="1000.00")
    view.update(b, source_run_id=b["run_id"], config=config, config_sha256=digest(config),
                valuation_at_utc=origin.AUCTION, published_at=origin.AUCTION,
                pages=research_pages(h.db, **args))
    return view


def read(view, clock=origin.AUCTION, permissions=("read", "export")):
    return Workspace(view, expected_sha256=digest(view), run_id=view["run_id"], account_id=view["account_id"],
                     now=clock, last_verified_at=origin.AUCTION, permissions=permissions)


def retract(h, clock):
    at = time(clock)
    judgment.withdraw(h.db, "j", previous_version=1, reason="fixture change",
                      effective_at=at, received_at=at, published_at=at)


def revise(h, clock):
    at = time(clock)
    h.req["decision_at"] = at
    h.issue(version=2, effective_at=at, published_at=at, received_at=at)


class ResearchReadback(unittest.TestCase):
    def case(self, route="joint"):
        self.h = origin.host()
        self.addCleanup(self.h.doCleanups)
        self.data, self.args = fixture(self.h, route)
        self.db = self.h.db
        self.plan = self.data["proposal"]["inputs"]["plan"]
        self.db.execute("PRAGMA query_only=ON")

    def page(self):
        return research_pages(self.db, **self.args)

    def change(self, fn):
        self.db.execute("PRAGMA query_only=OFF")
        try:
            fn()
        finally:
            self.db.execute("PRAGMA query_only=ON")

    def test_only_adopted_fields_and_three_distinct_clocks(self):
        self.case()
        writes = self.db.total_changes
        archive = origin.inspect(self.h, self.data)
        view = publish(self.h, self.args)
        a, = view["pages"]["research"]
        b, = view["pages"]["opportunities"]
        self.assertEqual(a["record_id"], b["record_id"])
        self.assertEqual(a["source_sha256"], archive["judgment_ref"])
        self.assertEqual(a["receipt_sha256"], archive["source_receipts"]["j"])
        self.assertEqual(a["policy_version"], self.h.draft["sha256"])
        self.assertEqual((a["version"], a["card_id"], a["counter_evidence"], a["evidence_ids"]),
                         (1, "j", ["gain"], ["profit"]))
        self.assertEqual([_time(x) for x in [a["decision_at"], a["first_visible_at"], a["available_at"],
                                            b["research_received_at"], b["available_at"]]],
                         [_time(time(t)) for t in ("09:20", "09:36", "09:40", "09:40", "09:45")])
        self.assertEqual((b["buy_price_cap"], b["price"], b["price_condition"], b["horizon"]),
                         ("10.50", "10.00", "未超过当时上限", "1m"))
        self.assertEqual(b["score_sha256"], archive["score_ref"])
        self.assertEqual(b["target_id"], self.data["receipt"]["target_sha256"])
        self.assertEqual(view, publish(self.h, self.args))
        self.assertEqual(writes, self.db.total_changes)
        self.assertNotIn("reviewer", json.dumps(read(view).export()))

    def test_research_has_no_invented_score_or_horizon(self):
        self.case("research")
        row, = self.page()["opportunities"]
        self.assertNotIn("score_sha256", row)
        self.assertIsNone(row["horizon"])
        self.assertEqual(row["route"], "research")

    def test_quant_does_not_invent_a_card(self):
        self.case("quant")
        self.assertEqual(self.page(), {})
        for page in ("opportunities", "research"):
            self.assertEqual(read(publish(self.h, self.args)).query(page)["status"], "gap")

    def test_filters_details_export_and_real_formatter(self):
        self.case()
        model = read(publish(self.h, self.args))
        for page, criteria in (("opportunities", dict(price_condition="未超过当时上限", horizon="1m")),
                               ("research", dict(card_id="j", version=1))):
            full = model.query(page)
            item, = full["items"]
            self.assertEqual(full, model.export(page, record_id=item["record_id"], filters=criteria))
            self.assertEqual(model.query(page, filters={"version": 2})["status"], "empty")
            self.assertIn("反证编号", render(full))
            self.assertIn("研究判断第 1 版", render(full))
            item["evidence_ids"].clear()
            self.assertEqual(model.query(page)["items"][0]["evidence_ids"], ["profit"])

    def test_export_requires_its_own_grant(self):
        self.case()
        model = read(publish(self.h, self.args), permissions=("read",))
        with self.assertRaisesRegex(ValueError, "EXPORT_FORBIDDEN"):
            model.export("research")

    def test_expiry_preserves_the_historical_evidence(self):
        self.case()
        snap = publish(self.h, self.args)
        for page in ("opportunities", "research"):
            shown = read(snap).query(page)
            expired = read(snap, origin.EXPIRY).export(page)
            self.assertEqual((shown["status"], expired["status"]), ("available", "expired"))
            self.assertEqual(shown["items"], expired["items"])

    def test_later_correction_or_withdrawal_cannot_rewrite_adopted_version(self):
        for change in (revise, retract):
            self.case()
            before = self.page()
            self.change(lambda: change(self.h, "10:02"))
            self.assertEqual(judgment.current(self.db, "j", at=origin.AUCTION)["version"], 2)
            self.assertEqual(before, self.page())
            with self.assertRaisesRegex(ValueError, "RECHECK_RESEARCH"):
                origin.inspect(self.h, self.data)

    def test_change_at_decision_rejects_the_original_card(self):
        for change in (revise, retract):
            self.case()
            self.change(lambda: change(self.h, "09:45"))
            with self.assertRaisesRegex(ValueError, "RECHECK_RESEARCH"):
                self.page()

    def test_same_card_wrong_run_rejected_by_both_paths(self):
        self.case()
        at = time("09:40")
        self.change(lambda: service.transfer(self.db, "pf", "j", run_id="other", transfer_id="o2",
                    receipt_id="i2", at=at, read_at=at, **self.h.host))
        self.data["references"]["j"] = "i2"
        self.args["expected_sha256"] = digest(self.args["sources"])
        for fn in (self.page, lambda: origin.inspect(self.h, self.data)):
            with self.assertRaisesRegex(ValueError, "RESEARCH_RUN_CONFLICT"):
                fn()

    def test_host_pin_and_journal_both_required(self):
        self.case()
        self.data["receipt"]["target_sha256"] = digest("replacement")
        with self.assertRaisesRegex(ValueError, "RESEARCH_INPUT_CHANGED"):
            self.page()
        self.args["expected_sha256"] = digest(self.args["sources"])
        with self.assertRaisesRegex(ValueError, "TARGET_RECEIPT_CONFLICT"):
            self.page()

    def test_source_drift_and_unavailable_review_terms(self):
        self.case()
        self.h.sources["gain"]["source_version"] = "edited"
        with self.assertRaisesRegex(ValueError, "RECHECK_RESEARCH"):
            self.page()
        self.args["host"] = None
        with self.assertRaisesRegex(ValueError, "RESEARCH_HOST_REQUIRED"):
            self.page()

    def test_revised_card_cannot_be_repinned_by_client(self):
        self.case()
        research = self.data["proposal"]["inputs"]["research"]
        research["cards"][0]["counter_evidence"] = []
        self.plan["research_sha256"] = digest(research)
        self.args["expected_sha256"] = digest(self.args["sources"])
        with self.assertRaisesRegex(ValueError, "RESEARCH_SOURCE_CONFLICT"):
            self.page()

    def test_cross_account_configuration_or_clock(self):
        self.case()
        for key in self.args["binding"]:
            with self.subTest(key=key), patch.dict(self.args["binding"],
                    {key: origin.AUCTION if key == "started_at" else "unrelated"}):
                with self.assertRaisesRegex(ValueError, "RESEARCH_RUN_SCOPE"):
                    self.page()

    def test_deleted_receipt_or_unbound_write_transaction(self):
        self.case()
        self.db.execute("PRAGMA query_only=OFF")
        with self.assertRaisesRegex(ValueError, "READ_ONLY_TRANSACTION_REQUIRED"):
            self.page()
        self.change(lambda: self.db.execute("CREATE TEMP TABLE quant_targets AS SELECT * FROM main.quant_targets"))
        self.change(lambda: self.db.execute("DELETE FROM main.quant_targets"))
        with self.assertRaisesRegex(ValueError, "MISSING_TARGET_RECEIPT"):
            self.page()


class ResearchHttp(unittest.TestCase):
    setUp = routes.PortalReadback.setUp
    prepare = routes.PortalReadback.prepare
    boot = routes.PortalReadback.boot
    path = routes.PortalReadback.path

    def test_two_pages_share_a_frozen_version_and_http_requires_the_displayed_pin(self):
        h = origin.host()
        self.addCleanup(h.doCleanups)
        data, args = fixture(h)
        origin.inspect(h, data)
        h.db.execute("PRAGMA query_only=ON")
        snap = publish(h, args)
        h.db.close()
        # Supply the isolated host fixture only. The actual route, DB reader and API remain unchanged.
        with patch.object(routes, "original", return_value=snap), patch.object(
                routes, "correction", return_value=correction(available_at="2099-01-01T00:00:00Z")):
            self.prepare(["read", "export"])

        def inspect(request):
            for page in ("research", "opportunities"):
                response, body = request(self.path(page=page))
                self.assertEqual(response, 200, body)
                view = json.loads(body)
                self.assertEqual(view["status"], "expired")
                self.assertEqual(view["items"], snap["pages"][page])
                params = dict(page=page, snapshot_sha256=self.pin, filters='{"version":1}',
                              record_id=view["items"][0]["record_id"])
                self.assertEqual(json.loads(request(self.path(**params, export=1))[1]), view)
                self.assertEqual(request(self.path(page=page, snapshot_sha256=digest("wrong"), export=1))[0], 409)
        self.boot(inspect)
