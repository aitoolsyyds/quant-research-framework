"""Cross-module acceptance with isolated host receipts. No formal data or deliveries."""
import json
from pathlib import Path
import sqlite3
from tempfile import TemporaryDirectory
import unittest
from unittest.mock import patch

import test_investment_policy as cfg
import test_investment_judgment as samples
import test_investment_valuation as money
import test_investment_intake as documents
from domains.control import contracts, storage
from domains.investment import feedback, judgment, service
from domains.opportunities import store, routes
from fixtures import research_handoff
import real_handoff


def time(clock):
    return "2024-03-06T" + clock + ":00-05:00"


class HostTests(unittest.TestCase):
    def setUp(self):
        f = self.f = cfg.InvestmentPolicyTests()
        f.setUp()
        self.addCleanup(f.doCleanups)
        db = self.db = f.db
        db.row_factory = sqlite3.Row
        db.execute("BEGIN IMMEDIATE")
        service.install(db)
        self.draft = draft = f.prepared()
        f.decision(draft)
        req, sources, _, terms = json.loads(json.dumps(samples.example()).replace("2026-03-06", "2024-03-06"))
        self.req, self.sources, self.terms = req, sources, terms
        for record in (req, terms):
            record.update(account_id="acct-A", strategy_id="value", instrument_id="security-A",
                          policy_version=draft["sha256"])
        req["claim"]["instrument_id"] = "security-A"
        for side in ("support", "against"):
            ref = req["claim"][side][0]
            source = sources[ref["id"]]
            source.update(instrument_id="security-A")
            ref["sha256"] = samples.pin(source)
        self.host = dict(resolve=sources.get, review_terms=lambda name, version, at: self.terms)

    def issue(self, **opts):
        return service.research_decision(self.db, "pf", self.req, **self.host,
                 **(dict(version=1, published_at=time("09:35"), received_at=time("09:36"),
                         effective_at=time("09:35")) | opts))

    def send(self, at="09:40", **opts):
        return service.transfer(self.db, "pf", "j", at=time(at), read_at=time(at),
                                run_id="run1", transfer_id="out", receipt_id="in", **self.host, **opts)

    def test_existing_route_to_control_and_feedback(self):
        item = self.issue()
        self.assertEqual(self.issue(), item)
        self.assertFalse(self.send("09:35")["eligible"])
        sent = self.send()
        self.assertTrue(sent["eligible"], sent)
        data = sent["packet"]["data"]
        self.assertEqual(data["buy_price_cap"], "10.50")
        self.assertEqual((data["first_visible_at"], data["card_digest"]),
                         ("2024-03-06T14:36:00.000000+00:00", contracts.digest(item)))
        self.assertEqual(sent["receipt"]["status"], "received")
        self.assertFalse(sent["execution_eligible"])
        self.assertEqual(sent, self.send())
        self.assertEqual(self.send(combined=True)["reason"], "score_missing")
        registration = service.register_study(self.db, "pf", "j", run_id="R", experiment_version="q",
                                             at=time("09:40"), read_at=time("09:45"), **self.host)
        self.assertEqual(registration["status"], "accepted")
        self.assertEqual(registration["plan_sha256"], contracts.digest(self.req["hypothesis"]))
        self.assertEqual(self.db.execute("select count(*) from control_contracts").fetchone()[0], 2)

    def test_revocation_invalidates_new_transfers_only(self):
        self.issue()
        self.f.decision(self.draft, action="withdraw", ref="r", at=time("10:00"))
        self.assertEqual(self.send("10:00")["reason"], "policy_changed")
        self.assertTrue(self.send()["eligible"])

    def test_wrong_goal_or_account(self):
        self.req["account_id"] = self.terms["account_id"] = "trial"
        self.assertIn("effective_policy", self.issue()["card"]["gaps"])
        self.assertFalse(self.send()["eligible"])

    def test_terms_revalidated_after_formation(self):
        self.issue()
        self.terms["risk_allowed"] = False
        self.assertEqual(self.send()["reason"], "terms_changed")

    def test_no_request_control_over_terms(self):
        self.req["terms"] = self.terms
        with self.assertRaisesRegex(ValueError, "UNSUPPORTED"):
            self.issue()

    def test_rollback_and_retry(self):
        self.db.execute("SAVEPOINT case1")
        self.issue()
        self.send()
        self.db.execute("ROLLBACK TO case1")
        self.assertFalse(self.send()["eligible"])
        self.assertEqual(self.db.execute("select count(*) from control_contracts").fetchone()[0], 0)
        self.issue()
        self.assertTrue(self.send()["eligible"])

    def test_failed_receipt_cannot_leave_a_second_outbox_entry(self):
        self.issue()
        first = self.send()
        args = dict(self.host, run_id="run2", transfer_id="new", at=time("09:41"), read_at=time("09:41"))
        with self.assertRaisesRegex(ValueError, "ID_CONTENT_CONFLICT"):
            service.transfer(self.db, "pf", "j", receipt_id="in", **args)
        self.assertTrue(self.db.in_transaction)
        self.assertEqual(self.send(), first)
        self.assertEqual(self.db.execute("SELECT count(*) FROM control_contracts").fetchone()[0], 2)
        self.assertTrue(service.transfer(self.db, "pf", "j", receipt_id="new-in", **args)["eligible"])

    def test_contract_rejects_backdated_packet_or_downgrade(self):
        self.issue()
        data = self.send()["packet"]["data"]
        for change in ({"first_visible_at": time("09:41")}, {"judgment_version": True},
                       {"card_digest": "fake"}, {"counter_evidence": []}, {"gaps": ["unknown"]}):
            with self.subTest(change=change), self.assertRaises(ValueError):
                contracts._validate_data("ResearchCard", data | change, contracts._time(time("09:40")))
        for decision in ("abandon", "watch", "insufficient_evidence"):
            other = dict(data, decision=decision, buy_price_cap=None,
                         gaps=["missing"] if decision == "insufficient_evidence" else [])
            contracts._validate_data("ResearchCard", other, contracts._time(time("09:40")))

    def test_withdrawn_card_blocks_study(self):
        self.issue()
        judgment.withdraw(self.db, "j", previous_version=1, reason="restated", published_at=time("10:00"),
                          received_at=time("10:00"), effective_at=time("10:00"))
        result = service.register_study(self.db, "pf", "j", run_id="r", experiment_version="q",
                                        at=time("10:00"), read_at=time("10:00"), **self.host)
        self.assertEqual(result["reason"], "withdrawn")
        self.assertTrue(self.send()["eligible"])

    def test_synthetic_control_reproduced_only_in_fixture(self):
        pack = store.read(store.P1_01 / "local_receipt.json", store.P1_RECEIPT_SHA)
        old = list(store.intake_synthetic())
        self.assertEqual(len(old), 3)
        for sample, key in zip(old, ("initial_card", "revised_card", "short_term_card"), strict=True):
            card = sample["card"]
            snap = research_handoff.publish(card["decision_at"], pack["manifest_sha256"])
            prior = pack["initial_card"]["card"] if key == "revised_card" else None
            rebuilt = research_handoff.judge(snap, card["snapshot_sha256"], instrument=card["instrument_id"],
                                             path=card["path"], previous=prior)
            self.assertEqual(rebuilt, pack[key])
            self.req = card
            with self.assertRaisesRegex(ValueError, "UNSUPPORTED"):
                self.issue()

    def test_estimated_publication_is_not_verified(self):
        for published in (None, "2024-01-01T10:01:00Z"):
            data = dict(published_at=published, available_at="2024-01-01T10:00:00Z",
                        ingested_at="2024-01-01T10:30:00Z",
                        source=dict(clock_basis="public_press_release_end_of_displayed_minute"))
            with self.assertRaisesRegex(real_handoff.p1.Rejection, "PUBLIC_CLOCK_UNVERIFIED"):
                real_handoff.visible_version([{"data": data}], "2024-01-01T11:30:00Z", "verified_public_minute")

    def test_missing_score_does_not_support_combined_use(self):
        item = self.issue()
        score = dict(ref="s", instrument_id="security-A", strategy_id="value",
                     judgment_digest=contracts.digest(item), source_version="v1", verified=True,
                     signal_available_at=time("09:38"), valid_until=time("12:00"),
                     score=None, missing_reason="insufficient_history")
        def submit():
            return self.send(combined=True, score_ref="s", verify_score=lambda key: score)
        self.assertFalse(submit()["eligible"])
        score.update(score="0.000000")
        self.assertFalse(submit()["eligible"])
        score.update(missing_reason=None)
        sent = submit()
        self.assertTrue(sent["eligible"])
        data = sent["packet"]["data"]
        self.assertEqual((data["score_ref"], data["score_version"], data["score_digest"]),
                         ("s", "v1", contracts.digest(score)))
        score["source_version"] = "v2"
        with self.assertRaisesRegex(ValueError, "ID_CONTENT_CONFLICT"):
            submit()


class Adapters(unittest.TestCase):
    def test_later_read_does_not_make_evidence_ready_before_processing(self):
        db = sqlite3.connect(":memory:")
        self.addCleanup(db.close)
        inbox = documents.build_intake(db, {"a": documents.source()})
        key = inbox.freeze("a", documents.PAGE)["evidence_id"]
        calls = []
        def extract(key, receipt):
            calls.append(key)
            return {"kind": "fact"}
        def resolve(at):
            return service.evidence_reader(inbox, instrument_id="sec-01", at=at,
                                           read_at=documents.CLOSE, extract=extract)(key)
        self.assertIsNone(resolve(documents.MON))
        self.assertEqual(calls, [])
        self.assertEqual(resolve(documents.OPEN)["id"], key)

    def test_pinned_facts_do_not_authenticate_a_modified_valuation(self):
        scenario = money.ValuationTests()
        scenario.setUp()
        report = scenario.report()
        controls = dict(instrument_id=money.SECURITY, currency="USD", basis="raw", quote="9.00",
                        inputs_digest=contracts.digest(report["facts"]),
                        quote_digest=contracts.digest(report["facts"]["market/price"]))
        report["valuation"]["value_per_share"]["base"] = "999.00"
        with self.assertRaises(ValueError):
            service.valuation_terms(report, controls, scenario="base", at=money.READ_AT,
                                    read_at=money.READ_AT)

    def test_init_is_empty_twice(self):
        with TemporaryDirectory(dir=storage.guard.ROOT / ".临时计算") as tmp, \
                patch.object(store, "intake_real", side_effect=AssertionError), \
                patch.object(store, "intake_synthetic", side_effect=AssertionError):
            path = Path(tmp) / "opportunities.sqlite3"
            routes.initialize(path)
            routes.initialize(path)
            db = sqlite3.connect(path)
            try:
                self.assertEqual(db.execute("SELECT count(*) FROM opportunity_version").fetchone()[0], 0)
            finally:
                db.close()

    def test_gap_and_correction_remove_source(self):
        db = sqlite3.connect(":memory:")
        self.addCleanup(db.close)
        receipts = {"a": documents.source(), "b": documents.correction()}
        inbox = documents.build_intake(db, receipts)
        key = inbox.freeze("a", documents.PAGE)["evidence_id"]
        def lookup(at):
            return service.evidence_reader(inbox, at=at, read_at=at, instrument_id="sec-01",
                                           extract=lambda k, h: {"kind":"fact"})(key)
        self.assertIsNone(lookup(documents.MON))
        self.assertEqual(lookup(documents.CLOSE)["excerpt"], "净利润 120.00 USD")
        inbox.freeze("b", documents.UPDATED)
        self.assertIsNone(lookup(documents.TUE))
        self.assertEqual(lookup(documents.CLOSE)["excerpt"], "净利润 120.00 USD")

    def test_recomputed_price_and_scope(self):
        v = money.ValuationTests()
        v.setUp()
        report = v.report()
        def reviewed(**changes):
            opts = dict(instrument_id=money.SECURITY, currency="USD", basis="raw", quote="9.00",
                        quote_digest=contracts.digest(report["facts"]["market/price"]),
                        inputs_digest=contracts.digest(report["facts"]))
            return service.valuation_terms(report, opts | changes, scenario="base", at=money.READ_AT,
                                           read_at=money.READ_AT)
        self.assertEqual(reviewed()["valuation_cap"], "11.00")
        for change in (dict(quote="9.01"), dict(instrument_id="wrong"), dict(basis="adjusted")):
            with self.assertRaises(ValueError):
                reviewed(**change)

    def upstream(self):
        from hashlib import sha256
        import test_support_integration as support
        case = support.CrossModuleTests()
        case.setUp()
        self.addCleanup(case.doCleanups)
        packet = case.prepare()
        args = dict(case.ctx, expected_sha256=sha256(packet.encode()).hexdigest(), instrument_id="ABC")
        def receive(body=packet, **changes):
            return service.read_close(body, case.batches, case.dataset, case.scope, **(args | changes))
        return case, packet, receive

    def test_independent_snapshot_rechecked_on_delivery(self):
        case, packet, receive = self.upstream()
        result = receive()
        self.assertEqual(result["price"], dict(value="10.50", currency="USD", unit="per_share"))
        self.assertFalse(result["execution_eligible"])
        self.assertEqual(result["first_readable_at"], "2026-03-06T21:13:00.000000+00:00")
        self.assertEqual(result["basis"], "split")
        with self.assertRaises(ValueError):
            receive(packet.replace("10.50", "10.51"))
        with self.assertRaises(ValueError):
            receive(instrument_id="wrong")
        case.licenses["terms"]["receivers"].remove("01")
        with self.assertRaises(ValueError):
            receive()

    def test_cli_has_no_execution_or_fallback(self):
        from contextlib import redirect_stderr, redirect_stdout
        from io import StringIO
        from domains.investment import __main__ as cli
        buf = StringIO()
        with patch.object(cli, "release_status", return_value={"status":"UNPUBLISHED"}), redirect_stdout(buf):
            cli.main(["status"])
        self.assertFalse(json.loads(buf.getvalue())["execution_eligible"])
        for args in (["run"], ["status"]):
            with patch.object(cli, "release_status", side_effect=RuntimeError), redirect_stderr(StringIO()):
                with self.assertRaises(SystemExit) as error:
                    cli.main(args)
                self.assertEqual(error.exception.code, 2)

    def test_stale_valuation_at_same_quote(self):
        v = money.ValuationTests()
        v.setUp()
        old = v.report()
        v.change("forecast/base", "fixed_operating_cost", value="110")
        current = v.report()
        opts = dict(instrument_id=money.SECURITY, currency="USD", basis="raw", quote="9.00",
                    quote_digest=contracts.digest(current["facts"]["market/price"]),
                    inputs_digest=contracts.digest(current["facts"]))
        def terms(row, **changes):
            return service.valuation_terms(row, opts | changes, scenario="base", at=money.READ_AT,
                                           read_at=money.READ_AT)
        with self.assertRaises(ValueError):
            terms(old)
        with self.assertRaises(ValueError):
            terms(current, quote_digest="a" * 64)
        self.assertEqual(terms(current)["valuation_cap"], "8.00")

    def test_extended_target_contract_pins_revision(self):
        fixture = json.loads((contracts.PACK_DIR / "fixture.json").read_bytes())["records"]
        target = dict(fixture["target"][0]["data"], judgment_version=2, card_digest="a"*64)
        def validate(**changes):
            contracts._validate_data("PortfolioTarget", target | changes, contracts._time(target["decision_at"]))
        validate()
        for change in (dict(judgment_version=True), dict(judgment_version="1.0.0"), dict(card_digest="x")):
            with self.assertRaises(ValueError):
                validate(**change)


class FilingTests(unittest.TestCase):
    """Real intake and valuation calls, fictitious reports and independent field offsets."""

    def setUp(self):
        self.db = sqlite3.connect(":memory:")
        self.addCleanup(self.db.close)
        self.grants, self.index = {}, {}
        self.inbox = documents.build_intake(self.db, self.grants)
        self.first = self.publish("a", "120", "600")
        self.query = dict(instrument_id=money.SECURITY, document_id="report-17",
                          at=documents.CLOSE, read_at=money.READ_AT, usage="replay",
                          extract=lambda key, pin: self.index[(key, pin)])

    def publish(self, key, profit, revenue, *, missing=False, extras="", **changes):
        quote = f"Operating profit {profit}\nRevenue {revenue}" + extras
        raw = f"Statement\n{quote}\nEnd"
        grant = documents.source(key, raw, security_id=money.SECURITY, location="annual",
                                 excerpt_sha256=documents.sha256(quote.encode()).hexdigest())
        if key != "a":
            grant = documents.replace(grant, revision_id=key, relation="revision",
                                      previous_revision="r1", published_at=documents.TUE,
                                      received_at=documents.TUE, available_at=documents.TUE,
                                      processed_at=documents.TUE)
        self.grants[key] = documents.replace(grant, **changes)
        evidence = self.inbox.freeze(key, None if missing else raw)["evidence_id"]
        i, j = len("Operating profit "), len(f"Operating profit {profit}\nRevenue ")
        fields = {"operating_profit": [i, i+len(profit)], "revenue": [j, j+len(revenue)]}
        self.index[evidence, grant.excerpt_sha256] = dict(
            unit="currency", currency="USD", basis="reported", start="2024-01-01",
            reportperiod="2024-12-31", dimension="ARY", fiscalperiod="2024-FY",
            kind="annual", spans=fields)
        return self.index[evidence, grant.excerpt_sha256]

    def review(self, **changes):
        return service.evaluate_filing(self.inbox, **(self.query | changes))

    def test_amendment_keeps_prior_margin_and_locator(self):
        original = self.review()
        self.assertEqual(original["statement"]["operating_margin_pct"], "20")
        self.publish("b", "102", "600")
        self.assertEqual(self.review(), original)
        amended = self.review(at=documents.TUE)
        self.assertEqual(amended["statement"]["operating_margin_pct"], "17")
        line = amended["facts"]["statement/operating_profit"]
        self.assertEqual(line["revision"], "b")
        self.assertIn(self.grants["b"].source_sha256, line["locator"])
        self.assertNotEqual(line["locator"], original["facts"]["statement/operating_profit"]["locator"])

    def test_receipt_and_public_availability_are_distinct(self):
        self.assertEqual(self.review(at=documents.MON)["status"], "unavailable")
        self.assertEqual(self.review(at=documents.MON, usage="historical_research")["status"], "calculated")
        self.publish("b", "102", "600", processed_at=documents.LATER)
        self.assertEqual(self.review(at=documents.TUE)["statement"]["operating_margin_pct"], "20")
        self.assertEqual(self.review(at=documents.TUE, usage="historical_research")
                         ["statement"]["operating_margin_pct"], "17")
        self.assertEqual(self.review(at=documents.LATER)["statement"]["operating_margin_pct"], "17")

    def test_normalize_all_money_but_preserve_audit_location(self):
        ref = self.publish("b", "0.12", "0.6", retention="excerpt", extras="\nMargin 20.00")
        ref["unit"] = "千元"
        raw = "Operating profit 0.12\nRevenue 0.6\nMargin "
        ref["spans"]["disclosed_margin_pct"] = [len(raw), len(raw)+5]
        report = self.review(at=documents.TUE)
        self.assertEqual(report["statement"]["operating_margin_pct"], "20")
        self.assertEqual(report["facts"]["statement/revenue"]["value"], "600")
        self.assertIn("千元", report["facts"]["statement/revenue"]["locator"])
        self.assertEqual(report["statement"]["disclosure_check"]["margin_pct"]["difference"], "0")

    def test_no_fallback_on_missing_original_or_conflicting_branches(self):
        self.publish("b", "102", "600", missing=True)
        self.assertNotIn("statement", self.review(at=documents.TUE))
        self.publish("c", "101", "600")
        self.assertNotIn("statement", self.review(at=documents.TUE))

    def test_missing_or_changed_grant_never_reuses_prior_version(self):
        self.publish("b", "102", "600")
        grant = self.grants.pop("b")
        self.assertEqual(self.review(at=documents.TUE)["status"], "unavailable")
        self.grants["b"] = documents.replace(grant, license_id="unrelated")
        self.assertEqual(self.review(at=documents.TUE)["status"], "unavailable")
        self.assertEqual(self.review()["status"], "calculated")

    def test_document_and_issuer_must_match(self):
        for changes in (dict(instrument_id="other"), dict(document_id="other"),
                        dict(document_id=None), dict(read_at=documents.MON)):
            self.assertNotIn("statement", self.review(**changes))

    def test_only_current_independently_indexed_rows(self):
        self.publish("b", "102", "600")
        self.index.popitem()
        self.assertEqual(self.review(at=documents.TUE)["status"], "unavailable")
        i, j = self.first["spans"]["revenue"]
        for span in ([i, j-1], [i+1, j], [i, 9999], [True, j],
                     self.first["spans"]["operating_profit"]):
            self.first["spans"]["revenue"] = span
            self.assertEqual(self.review()["status"], "unavailable", span)

    def test_reject_mixed_period_unsupported_units_and_adjusted_values(self):
        for key, value in (("basis", "adjusted"), ("kind", "ytd"), ("dimension", "ART"),
                           ("fiscalperiod", "2024-Q4"), ("unit", "USD-ish"), ("currency", "ZZZ")):
            with self.subTest(key=key):
                original = self.first[key]
                self.first[key] = value
                self.assertEqual(self.review()["status"], "unavailable")
                self.first[key] = original

    def test_permission_loss_during_extraction_returns_no_amounts(self):
        def revoke(key, pin):
            self.grants.clear()
            return self.index[key, pin]
        report = self.review(extract=revoke)
        self.assertEqual(report["status"], "unavailable")
        self.assertFalse(report["facts"])

    def test_zero_denominator_and_version_change_during_review(self):
        self.publish("b", "102", "0")
        self.assertEqual(self.review(at=documents.TUE)["reason"], "zero_revenue")
        def branch(key, pin):
            self.publish("c", "101", "620")
            return self.index[key, pin]
        result = self.review(at=documents.TUE, extract=branch)
        self.assertFalse(result["facts"])
        self.assertNotIn("statement", result)

    def test_reviewed_filing_flows_to_forecast_and_verified_cap(self):
        rows = money.fixture_cells()
        def other(security, group, field, *args):
            self.assertNotEqual(group, "statement")
            return rows[group, field]
        opts = dict(at=money.AS_OF, usage="historical_research", read_other=other,
                    stage="S02-10", scenario="base", forecast_method="volume_price_cost",
                    valuation_method="forward_ev_ebit")
        missing = self.review(**opts)
        self.assertEqual(missing["reason"], "missing_evidence:statement/one_off_operating_gain")
        self.assertNotIn("valuation", missing)
        amended = self.publish("b", "120", "600", extras="\nOne-off gain 20")
        span = len("Operating profit 120\nRevenue 600\nOne-off gain ")
        amended["spans"]["one_off_operating_gain"] = [span, span+2]
        r = self.review(**opts)
        self.assertEqual(r["status"], "calculated", r.get("reason"))
        self.assertEqual(r["forecast"]["revenue"], "1000")
        controls = dict(instrument_id=money.SECURITY, quote="9", currency="USD", basis="raw",
                        inputs_digest=contracts.digest(r["facts"]),
                        quote_digest=contracts.digest(r["facts"]["market/price"]))
        terms = service.valuation_terms(r, controls, scenario="base", at=money.READ_AT, read_at=money.READ_AT)
        self.assertEqual(terms["valuation_cap"], "11.00")


class MarketDeliveryTests(unittest.TestCase):
    """Two fictional securities and a Friday/Monday pair across the NY clock change."""
    days = ("2026-03-06", "2026-03-09")
    now = "2026-03-09T20:20:00Z"
    early = "2026-03-09T20:06:00Z"
    start = "2026-03-01T00:00:00Z"

    def setUp(self):
        from test_support_universe import CALENDAR
        self.db = sqlite3.connect(":memory:")
        self.addCleanup(self.db.close)
        self.db.row_factory = sqlite3.Row
        service.install(self.db)
        self.db.execute("BEGIN")
        self.identity = "ABC"
        self.inbox = service.intake.Intake(self.db, resolve=lambda _: None, identify=lambda *_: self.identity)
        self.calendar = dict(CALENDAR, market="XNAS", source="fixture", version="calendar-v1",
                             received_at=self.start, processed_at=self.start)
        self.authority = dict(scope_id="research", purpose="test", mode="historical",
                              rule_version="test-change", min_samples=2, asset_ids=["ABC","XYZ"],
                              calendars=[self.calendar], pins={"ABC": {}, "XYZ": {}})
        self.feeds = {}
        self.reads = []
        self.options = dict(request_id="task-1", subject="Example", question="最近利润变强",
                            path="short_term", scope_id="research", related=["XYZ"],
                            first_day=self.days[0], last_day=self.days[-1], at=self.now, read_at=self.now,
                            resolve_scope=lambda *_: self.authority, resolve_day=self.lookup)
        self.populate()

    def populate(self, replay=False):
        from hashlib import sha256
        import test_support_integration as src
        self.authority["mode"] = "replay" if replay else "historical"
        for i, day in enumerate(self.days):
            def clock(minutes):
                return f"{day}T{21-i}:{minutes:02}:00Z"
            pub, avail, ingest, ready = map(clock, (4, 5, 12, 13))
            cutoff = ready if replay else clock(6)
            times = dict(received_at=self.start, processed_at=self.start)
            symbols = ["ABC", "XYZ"]
            scope = src.scope(*symbols, **times)
            dataset = dict(version="frozen-v1", records=[src.history(s, **times) for s in symbols])
            universe = src.universe.build_universe_snapshot(dataset, scope, cutoff, replay=replay)
            observations, records = [], []
            for asset, price in zip(symbols, (("10.50", "9.00"), ("11.25", "8.00"))[i]):
                observations.append(dict(key=asset, observation_date=day, revision=1, verified=True,
                    evidence_ref="raw", published_at=pub, available_at=avail, received_at=ingest,
                    processed_at=ready, effective_from=pub, data=dict(field="close", currency="USD",
                    adjustment="split", actions=[], value=price)))
                records.append(dict(security_id=asset, batch_ids=["raw"], published_at=pub,
                    available_at=avail, ingested_at=ingest, processed_at=ready,
                    values=dict(price=dict(value=price, unit="per_share", currency="USD"))))
            raw = src.encode(observations)
            pin = sha256(raw).hexdigest()
            projection = src.sources.ReadScope("test", "prices", ("close","date"), day, day, "daily", ("XNAS",))
            grant = src.sources.SourceLicense(projection, "terms", "not_required", self.start,
                                              "2026-03-11T00:00:00Z", research=True, retention=True)
            batches = src.sources.SourceBatches({projection.dataset_key: "fixture"},
                {projection.dataset_key: grant}.get,
                lambda *_, b=raw, h=pin: src.sources.RawRead(b, 2, h))
            batches.acquire("raw", projection, src.sources.Publication("document","v1",pub,avail), at=ingest)
            licenses = {"terms": dict(source_ref="test", purpose="test", fields=["price"],
                receivers=["05","01"], valid_from=self.start, valid_until=grant.valid_until)}
            plan = dict(snapshot_id=day, run_id="proof", source_ref="fixture", purpose="test", as_of=cutoff,
                mode=self.authority["mode"], eligibility=dict.fromkeys(symbols,"eligible"), allow_gaps=False,
                versions=dict(code_commit="test", dataset_commit="v1", transform="split-close-v1",
                    config="c", rule_version="q", universe_version=universe["snapshot_sha256"]),
                inputs={"raw": dict(license_id="terms", source_ref="test", sha256=pin)},
                rules=dict(max_age_seconds=4000, fields={"price":dict(unit="per_share",currency="USD",
                    min="0.01", max="100")}), records_digest=sha256(src.encode(records)).hexdigest())
            delivery = dict(batches=batches, dataset=dataset, scope=scope, plan=plan, licenses=licenses)
            packet = src.pipeline.prepare_close(**delivery, now=self.now)
            digest = sha256(packet.encode()).hexdigest()
            for asset in symbols:
                status = dict(instrument_id=asset, session=day, snapshot_sha256=digest,
                    observed_at=clock(0), available_at=pub, received_at=ingest, processed_at=ready,
                    suspended=False, source_ref="status/" + asset + "/" + day, version="v1")
                self.feeds[asset,day] = dict(delivery, packet=packet, status=status)
                self.authority["pins"][asset][day] = dict(close=digest, status=contracts.digest(status))

    def lookup(self, asset, day, at, read_at):
        self.reads.append((asset, day))
        return self.feeds.get((asset, day))

    def review(self, **changes):
        return service.review_market(self.inbox, **(self.options | changes))

    def status(self, **changes):
        item = self.feeds["ABC",self.days[1]]["status"]
        item.update(changes)
        self.authority["pins"]["ABC"][self.days[1]]["status"] = contracts.digest(item)

    def assert_empty(self):
        for table in ("inv_intake_tasks", "inv_context_snapshots"):
            self.assertEqual(self.db.execute("SELECT count(*) FROM " + table).fetchone()[0], 0)

    def test_day_packets_reach_inbox_context_and_trend(self):
        r = self.review()
        self.assertEqual(self.inbox.task(r["task"]["research_id"]), r["task"])
        self.assertEqual(r["market"]["snapshot_id"], r["task"]["research_id"])
        self.assertEqual(r["market"]["comparison"]["sample_count"], 2)
        self.assertTrue(r["market"]["comparison"]["usable"])
        self.assertIsNone(r["market"]["comparison"]["analysis"])
        self.assertEqual(r["trend"]["change"], "0.75")
        self.assertEqual(r["trend"]["sessions"], list(self.days))
        self.assertFalse(r["execution_eligible"])
        self.assertEqual(set(self.reads), set(self.feeds))
        self.assertEqual(r, self.review())

    def test_identity_pending_never_looks_up_prices(self):
        self.identity = None
        r = self.review(resolve_scope=lambda *_: self.fail("scope lookup"))
        self.assertEqual(r["task"]["status"], "pending_identity")
        self.assertIsNone(r["market"])
        self.assertIsNone(r["trend"])
        self.assertFalse(self.reads)

    def test_refused_peer_never_read(self):
        self.authority["asset_ids"] = ["ABC"]
        r = self.review()
        self.assertEqual(r["market"]["denied_assets"], ["XYZ"])
        self.assertFalse(r["market"]["comparison"]["usable"])
        self.assertEqual({s for s,d in self.reads}, {"ABC"})
        self.assertEqual(r["trend"]["change"], "0.75")

    def test_missing_session_or_status_never_makes_a_trend(self):
        for n, change in enumerate((dict(suspended=True), dict(suspended=None), dict(suspended=0))):
            self.status(**change)
            r = self.review(request_id=str(n))
            self.assertIsNone(r["trend"]["change"])
            self.assertFalse(r["market"]["comparison"]["usable"])
            self.assertTrue(r["gaps"])
        del self.feeds["ABC",self.days[1]]
        r = self.review(request_id="missing")
        self.assertIsNone(r["trend"]["change"])
        self.assertIn("missing:" + self.days[-1], r["trend"]["limitations"])

    def test_scope_and_snapshots_are_not_interchangeable(self):
        for field,value in (("scope_id","other"), ("purpose","other"), ("mode","replay"),
                            ("asset_ids",["XYZ"])):
            with self.subTest(field=field), self.assertRaises((PermissionError,ValueError)):
                self.review(resolve_scope=lambda *_: dict(self.authority, **{field:value}))
        with self.assertRaises(ValueError):
            self.review(resolve_day=lambda s,d,*_: self.feeds[s,self.days[-1]])
        self.assert_empty()

    def test_mismatched_status_or_modified_packet_denied(self):
        feed = self.feeds["ABC",self.days[0]]
        for field,value in (("packet",feed["packet"].replace("10.50","10.51")),
                            ("status",dict(feed["status"],version="v2"))):
            with self.subTest(field=field), patch.dict(feed,{field:value}), self.assertRaises(ValueError):
                self.review()
        original = self.feeds["ABC",self.days[1]]["status"].copy()
        for field,value in (("instrument_id","XYZ"), ("session",self.days[0]), ("snapshot_sha256","0"*64)):
            with self.subTest(field=field):
                self.status(**(original | {field:value}))
                with self.assertRaises(ValueError):
                    self.review()
                self.assert_empty()

    def test_calendar_gaps_and_premature_publications(self):
        with patch.dict(self.calendar, closed_dates=["2026-03-08"]), self.assertRaises(ValueError):
            self.review()
        self.assertFalse(self.reads)
        for t in ("2026-03-09T19:59:00Z","2026-03-09T20:05:01Z"):
            self.status(observed_at=t)
            with self.assertRaises(ValueError):
                self.review()
        self.assert_empty()

    def test_historical_cutoff_does_not_imply_readiness(self):
        r = self.review(at=self.early)
        self.assertEqual(r["market"]["comparison"]["sample_count"], 2)
        self.assertIsNone(r["trend"]["change"])
        self.assertNotIn("missing:"+self.days[0], r["trend"]["limitations"])
        self.assertIn("missing:"+self.days[1], r["trend"]["limitations"])

    def test_replay_requires_processing_and_respects_late_status(self):
        self.populate(replay=True)
        self.status(processed_at="2026-03-09T20:19:00Z")
        earlier = self.review(at="2026-03-09T20:16:00Z")
        self.assertIsNone(earlier["trend"]["change"])
        self.assertFalse(earlier["market"]["comparison"]["usable"])
        self.assertEqual(self.review(request_id="ready")["trend"]["change"], "0.75")

    def test_current_market_grant_denies_before_first_read(self):
        for denial in (dict(revoked=True), dict(revoked=0), dict(eligible=False), dict(licensed=1),
                       dict(licensed=False), dict(withdrawn_at=self.now), dict(revoked_at=self.start),
                       dict(disposition="deny"), dict(status="withdrawn"), dict(unknown_limit=True),
                       dict(valid_until=None), dict(valid_from="2026-03-10T00:00:00Z"),
                       dict(valid_until="2026-03-09T20:21:00"), dict(valid_until=self.now)):
            with self.subTest(denial=denial):
                with self.assertRaises((PermissionError, ValueError)):
                    self.review(resolve_scope=lambda *_: self.authority | denial)
                self.assertEqual(self.reads, [])
                self.assert_empty()

    def test_market_grant_uses_read_clock_on_retry(self):
        self.authority.update(licensed=True, status="active", revoked=False, valid_from=self.now,
                              valid_until="2026-03-09T21:21:00+01:00")
        first = self.review()
        self.assertTrue(first["market"]["comparison"]["usable"])
        self.reads.clear()
        with self.assertRaises(PermissionError):
            self.review(read_at="2026-03-09T20:21:00Z")
        self.assertEqual(self.reads, [])
        self.assertEqual(service.context.read_snapshot(self.db, "market", first["task"]["research_id"]),
                         first["market"])

    def test_market_grant_rechecked_before_reread_and_return(self):
        for slot in (2, 3):
            with self.subTest(slot=slot):
                grants = [self.authority] * (slot - 1) + [dict(self.authority, revoked=True)]
                self.reads.clear()
                with self.assertRaises(PermissionError):
                    self.review(resolve_scope=lambda *_: grants.pop(0))
                self.assertFalse(grants)
                self.assertEqual(len(self.reads), (slot - 1) * len(self.feeds))
                self.assert_empty()

    def test_current_receiving_permission_checked_on_retry(self):
        first = self.review()
        self.feeds["ABC",self.days[0]]["licenses"]["terms"]["receivers"].remove("01")
        with self.assertRaises((PermissionError,ValueError)):
            self.review()
        self.assertEqual(service.context.read_snapshot(self.db,"market",first["task"]["research_id"]),first["market"])

    def test_changed_revision_by_review_time_rejects_earlier_close(self):
        from domains.data_support.sources import Publication, ReadScope
        day = self.days[0]
        b = self.feeds["ABC",day]["batches"]
        scope = ReadScope("test","prices",("close","date"),day,day,"daily",("XNAS",))
        b.acquire("edit",scope,Publication("document","v2",day+"T21:04:00Z",day+"T22:00:00Z","v1"),
                  at=day+"T22:01:00Z")
        with self.assertRaises(ValueError):
            self.review()
        self.assert_empty()

    def test_changed_scope_during_read_rolls_back_both_records(self):
        def revoke(*args):
            self.authority["asset_ids"] = ["ABC"]
            return self.lookup(*args)
        with self.assertRaises((ValueError,PermissionError)):
            self.review(resolve_day=revoke)
        self.assert_empty()

    def test_saved_market_does_not_change_with_later_inputs(self):
        first = self.review()
        self.feeds["ABC","2026-03-10"] = None
        self.assertEqual(self.review(),first)
        self.assertNotIn(("ABC","2026-03-10"), self.reads)
        self.status(suspended=True)
        with self.assertRaises(ValueError):
            self.review()
        self.assertEqual(service.context.read_snapshot(self.db,"market",first["task"]["research_id"]),first["market"])


class CitationTests(unittest.TestCase):
    """Synthetic two-page document. No live issuer, index, account or scheduler."""

    def setUp(self):
        from domains.data_support import evidence_access as access
        from test_support_evidence_access import fixture_chunk

        self.access = access
        self.db = sqlite3.connect(":memory:")
        self.addCleanup(self.db.close)
        self.db.row_factory = sqlite3.Row
        service.install(self.db)
        self.db.execute("BEGIN")
        self.blocked = False
        self.opens = 0
        self.reader = object()
        self.first = "上一页\n"
        self.page = documents.PAGE
        self.text = self.first + self.page
        self.quote = self.page.splitlines()[1]
        self.start = self.page.index(self.quote)
        self.raw = b"synthetic binary input, two pages"
        self.sha = lambda x: documents.sha256(x).hexdigest()
        self.doc = self.sha(self.raw)
        self.meta = dict(source_id="report-17",revision_id="r1",source_sha256=self.doc,
                         available_at=documents.MON,received_at=documents.OPEN)
        self.body = json.dumps(dict(manifest=self.meta, pages={"1": self.first,"2": self.page},
                                    chunks=[fixture_chunk(2,self.page,source=self.doc)]))
        self.span = access.ReviewedExcerpt(2,self.start,self.start+len(self.quote),"3")
        self.grant = access.EvidenceGrant("report-17","r1",self.doc,self.sha(self.body.encode()),
                                        documents.OPEN,frozenset({"search"}),(self.span,))
        self.address = "urn:evidence:report-17#page=2&table=3"
        self.src = documents.source("a",self.text,source_id="report-17",address=self.address,
            location=self.address,received_at=documents.OPEN,retention="excerpt",
            start=len(self.first)+self.start,end=len(self.first)+self.span.end,
            excerpt_sha256=self.sha(self.quote.encode()))
        self.receipts = {"a":self.src}
        self.inbox = documents.build_intake(self.db,self.receipts)
        self.task = self.inbox.submit("q","利润变强了吗",subject="EX",path="value",as_of=documents.CLOSE)
        self.pin = dict(receipt_id="a",document_sha256=self.doc,text_sha256=self.src.source_sha256,
                        index_sha256=self.grant.index_sha256,page_start=len(self.first),table="3",query="120.00")
        self.search = access.EvidenceAccess(self.verify,lambda *_: self.body)
        self.note = dict(instrument_id="sec-01",direction="neutral",horizon="1 month",expires_at=documents.LATER,
            reason="核对利润",uncertainty="尚需复核",original="个人看法",
            source=dict(source="personal",version="v1",locator="entry-3"))
        self.host = self.reader_at()

    def reader_at(self,now=documents.CLOSE):
        return service.CitedViews(self.inbox, access=self.search, context=self.reader, now=now,
            resolve_pin=lambda receipt,at,checked: self.pin, read_original=self.read)

    def verify(self,request,context):
        if context is not self.reader or self.blocked:
            return self.access.AccessDenial.REVOKED
        return self.grant

    def read(self,receipt,now):
        self.opens += 1
        self.assertEqual(receipt,"a")
        return self.raw,self.text

    def register(self, name="v", version=1, host=None, **changes):
        return (host or self.host).register(self.task["research_id"],"a",name,version,**(self.note|changes))

    def fusion(self, host=None, cutoff=documents.TUE):
        return service.views.fusion_handoff(self.db,["v"],cutoff=cutoff,mode="replay",citations=host)

    def count(self):
        return [self.db.execute("SELECT count(*) FROM "+p).fetchone()[0] for p in
                ("inv_views_records","inv_intake_evidence","inv_intake_links")]

    def test_search_to_frozen_source_and_personal_view(self):
        view = self.register()
        self.assertEqual(view["status"],"active")
        ref, = view["evidence"]
        self.assertEqual((ref["source"],ref["version"],ref["locator"]),("report-17","r1",self.address))
        self.assertEqual(self.count(),[1,1,1])
        frozen = self.inbox.evidence(view["evidence_id"])
        self.assertEqual(frozen["quote"],self.quote)
        self.assertIsNone(frozen["content"])
        self.assertNotIn(self.quote,json.dumps(view,ensure_ascii=False))
        self.assertNotIn("非公开段落","".join(self.db.iterdump()))
        self.assertEqual(len(self.fusion(self.reader_at(documents.TUE))["handoff"]["views"]),1)

    def test_no_verifier_or_revoked_search_cannot_feed_fusion(self):
        self.register()
        self.assertFalse(self.fusion()["handoff"]["views"])
        self.blocked = True
        self.assertFalse(self.fusion(self.reader_at(documents.TUE))["handoff"]["views"])
        self.assertNotIn("report-17",json.dumps(self.fusion(self.reader_at(documents.TUE))))
        with self.assertRaises(PermissionError):
            self.register("other")
        self.assertEqual(self.count(),[1,1,1])

    def test_retention_revocation_hides_active_source(self):
        self.register()
        self.receipts.clear()
        latest = service.views.history(self.db,"view","v",cutoff=documents.TUE,
                                       citations=self.reader_at(documents.TUE))[-1]
        self.assertEqual((latest["status"],latest["evidence"]),("evidence_unverified",[]))
        self.assertNotIn(self.address,json.dumps(latest))
        self.assertEqual(self.opens,1)

    def test_no_retention_no_original_read(self):
        self.receipts.clear()
        with self.assertRaises(PermissionError):
            self.register()
        self.assertEqual(self.opens,0)
        self.assertEqual(self.count(),[0,0,0])

    def test_no_index_no_preview_fallback(self):
        self.pin["query"] = "120"
        with self.assertRaises(PermissionError):
            self.register()
        self.pin["query"] = "120.00"
        self.body = None
        with self.assertRaises(PermissionError):
            self.register()
        self.assertEqual(self.opens,0)
        self.assertEqual(self.count(),[0,0,0])

    def test_partial_redaction_not_restored_from_source(self):
        self.grant = documents.replace(self.grant,excerpts=(documents.replace(
            self.span,redact=((self.start,self.start+2),)),))
        with self.assertRaises(PermissionError):
            self.register()
        self.assertEqual(self.opens,0)

    def test_wrong_account_or_security_cannot_bind(self):
        self.reader = object()
        with self.assertRaises(PermissionError):
            self.register()
        self.host = self.reader_at()
        with self.assertRaises(PermissionError):
            self.register(instrument_id="sec-02")
        self.assertEqual(self.opens,0)

    def test_unmatched_binary_or_extraction_rolls_back(self):
        raw,text = self.raw,self.text
        for self.raw,self.text in ((raw+b".",text),(raw,text+"!")):
            with self.assertRaises(ValueError):
                self.register()
            self.assertEqual(self.count(),[0,0,0])
            self.assertTrue(self.db.in_transaction)

    def test_index_locator_and_offset_independently_checked(self):
        pin = self.pin
        for diff in (dict(page_start=0),dict(index_sha256="f"*64),dict(table="4"),
                     dict(document_sha256="a"*64),dict(text_sha256="b"*64),dict(receipt_id="b")):
            self.pin = pin | diff
            with self.assertRaises((PermissionError,ValueError)):
                self.register()
            self.assertEqual(self.count(),[0,0,0])
        self.pin = pin
        self.receipts["a"] = documents.replace(self.src,location=self.address+"5")
        with self.assertRaises((PermissionError,ValueError)):
            self.register()
        self.assertEqual(self.opens,0)

    def test_missing_original_records_gap_then_recovers_once(self):
        self.host.read_original = lambda *_:None
        missing = self.register()
        self.assertEqual(missing["status"],"missing_original")
        self.assertEqual(self.count(),[0,1,0])
        self.host.read_original = self.read
        self.assertEqual(self.register(),self.register())
        self.assertEqual(self.count(),[1,2,1])

    def test_changed_permission_during_read_is_atomic(self):
        def revoke(*args):
            self.blocked = True
            return self.raw,self.text
        self.host.read_original = revoke
        with self.assertRaises(PermissionError):
            self.register()
        self.assertEqual(self.count(),[0,0,0])
        self.assertTrue(self.db.in_transaction)
        self.assertEqual(self.inbox.task(self.task["research_id"]),self.task)

    def test_source_late_for_task_or_for_replay(self):
        self.receipts["a"] = documents.replace(self.src,processed_at=documents.TUE)
        with self.assertRaises(PermissionError):
            self.register(host=self.reader_at(documents.TUE))
        self.receipts["a"] = self.src
        self.register(host=self.reader_at(documents.TUE))
        self.assertFalse(self.fusion(self.reader_at(documents.TUE),documents.CLOSE)["handoff"]["views"])
        self.assertEqual(len(self.fusion(self.reader_at(documents.TUE))["handoff"]["views"]),1)

    def test_new_document_revision_disables_original_citation(self):
        self.register()
        self.grant = documents.replace(self.grant,revision_id="r2")
        self.assertFalse(self.fusion(self.reader_at(documents.TUE))["handoff"]["views"])
        self.grant = documents.replace(self.grant,revision_id="r1")
        self.receipts["b"] = documents.correction(source_id="report-17")
        self.inbox.freeze("b",documents.UPDATED)
        self.assertFalse(self.fusion(self.reader_at(documents.TUE))["handoff"]["views"])
        self.assertEqual(len(self.fusion(self.host,documents.CLOSE)["handoff"]["views"]),1)

    def test_duplicate_conflict_and_caller_rollback(self):
        self.register()
        with self.assertRaises(ValueError):
            self.register(direction="bullish")
        self.assertEqual(self.count(),[1,1,1])
        self.db.rollback()
        self.assertEqual(self.count(),[0,0,0])

    def test_reference_only_no_copy_and_opposing_views(self):
        self.receipts["a"] = documents.replace(self.src,retention="reference")
        v = self.register(direction="bearish")
        self.register("second",direction="bullish")
        self.assertIsNone(self.inbox.evidence(v["evidence_id"])["quote"])
        self.assertNotIn(self.quote,"".join(self.db.iterdump()))
        self.assertEqual(self.count(),[2,1,2])
        result = service.views.views_for_instrument(self.db,"sec-01",cutoff=documents.CLOSE,citations=self.host)
        self.assertEqual({x["direction"] for x in result if x["status"]=="active"},{"bearish","bullish"})

    def test_withdrawal_expiry_and_tampered_link(self):
        self.register()
        self.assertFalse(self.fusion(self.reader_at(documents.LATER),documents.LATER)["handoff"]["views"])
        service.views.withdraw_view(self.db,"v",2,source=self.note["source"],reason="更正",
                                    available_at=documents.TUE,recorded_at=documents.TUE)
        self.assertFalse(self.fusion(self.reader_at(documents.TUE))["handoff"]["views"])
        self.db.execute("DELETE FROM inv_intake_links")
        self.assertFalse(self.fusion(self.host,documents.CLOSE)["handoff"]["views"])

    def test_previous_style_unbound_reference_is_not_permission(self):
        service.views.register_view(self.db,"v",1,**self.note,available_at=documents.CLOSE,
            recorded_at=documents.CLOSE,evidence=[dict(source="report-17",version="r1",
            locator=self.address,available_at=documents.MON,read_at=documents.OPEN,fact_id="1"*64)])
        self.assertFalse(self.fusion(self.reader_at(documents.TUE))["handoff"]["views"])

    def test_later_retry_preserves_first_clock_and_never_recreates_link(self):
        first = self.register()
        later = self.reader_at(documents.TUE)
        self.assertEqual(self.register(host=later),first)
        self.assertEqual(self.count(),[1,1,1])
        self.db.execute("DELETE FROM inv_intake_links")
        with self.assertRaises(PermissionError):
            self.register(host=later)
        self.assertEqual(self.count(),[1,1,0])

    def test_altered_view_body_does_not_inherit_citation(self):
        self.register()
        self.db.execute("UPDATE inv_views_records SET payload=replace(payload,'neutral','bullish')")
        self.assertFalse(self.fusion(self.reader_at(documents.TUE))["handoff"]["views"])

    def test_withdrawn_latest_does_not_read_previous_index(self):
        self.register()
        service.views.withdraw_view(self.db,"v",2,source=self.note["source"],reason="撤回",
                                    available_at=documents.TUE,recorded_at=documents.TUE)
        with patch.object(self.search,"search",side_effect=AssertionError("obsolete read")):
            self.assertFalse(self.fusion(self.reader_at(documents.TUE))["handoff"]["views"])
            with self.assertRaises(ValueError):
                self.register(host=self.reader_at(documents.TUE))


class ReviewBridgeTests(unittest.TestCase):
    """Recorded evidence only. Four invented securities and two disjoint windows."""

    def setUp(self):
        from test_quant_evaluation import attempts, period, split, fx
        from test_investment_feedback import card_fixture
        from copy import deepcopy

        self.t, self.fx, self.copy = fx.t, fx, deepcopy
        self.db = sqlite3.connect(":memory:")
        self.addCleanup(self.db.close)
        self.db.row_factory = sqlite3.Row
        service.install(self.db)
        self.db.execute("BEGIN")
        t = self.t
        self.records, self.reads = {}, []
        self.review = service.ResearchReview(self.resolve, at=t(20), read_at=t(22))
        periods = [period(6), period(13)]
        self.split = split(periods[0])
        self.inputs = self.add(
            "validation_inputs",
            "input/1",
            18,
            periods=periods,
            attempts=attempts(),
            reviewed_at=t(18),
            protocol_ref="pre/1",
        )
        self.scope = dict(
            market="nasdaq_common_stock",
            horizon="1d",
            data_ref="d1",
            objective="selection",
            factor_version="change/r1",
            rule_version="v2",
        )
        self.add("policy", "policy/1", 1, rule=dict(self.scope, cost_model_ref="fee/1"), status="effective")
        self.add("factor_report", "report/1", 1, **self.scope, run_ref="initial", calculation="pass")
        self.plan = self.add(
            "factor_plan",
            "plan/1",
            1,
            **self.scope,
            baseline_ref="base",
            criteria_ref="criteria",
            cost_model_ref="fee/1",
            protocol_ref="pre/1",
        )
        self.validation = self.add(
            "factor_validation",
            "val/1",
            19,
            **self.scope,
            run_ref="run-a",
            started_at=t(3),
            plan_ref="plan/1",
            report_ref="report/1",
            criteria_ref="criteria",
            baseline_ref="base",
            cost_model_ref="fee/1",
            calculation="pass",
            selection="pass",
            after_cost="pass",
            incremental="pass",
            inputs_ref="input/1",
            holdout_sha256=self.pin(),
        )
        self.protocol = self.add(
            "validation_protocol",
            "pre/1",
            2,
            split=deepcopy(self.split),
            run_id="run-a",
            factor_plan_sha256=contracts.digest(self.plan),
            report_ref="report/1",
        )
        self.card = card_fixture()
        body = self.card["card"]
        body["instrument_id"] = "A"
        study = body["hypothesis"]
        study["plan"].update(
            start=self.split["test_start"],
            end=t(17),
            review_at=t(19),
            measure="rank_ic",
            data_ref="d1",
            statement="Positive rank association",
            target="0",
            falsifier="Nonpositive association",
        )
        study["plan_sha256"] = contracts.digest(study["plan"])
        self.records["reviewed_card", "card-1"] = self.card

    def add(self, kind, ref, day, **data):
        row = dict(source_ref=ref, available_at=self.t(day), **data)
        self.records[kind, ref] = row
        return row

    def resolve(self, kind, ref, *, as_of, read_at):
        self.reads.append((kind, ref, as_of, read_at))
        return self.copy(self.records.get((kind, ref)))

    def pin(self):
        from domains.quant.evaluation import review_holdout

        return review_holdout(
            self.inputs["periods"], self.split, self.inputs["attempts"], as_of=self.inputs["reviewed_at"]
        )["sha256"]

    def assess(self, key="a"):
        return self.review.assess(
            self.db, key, policy_ref="policy/1", report_ref="report/1", validation_ref="val/1"
        )

    def request(self, *, late=False):
        req = feedback.submit(
            self.db,
            run_id="question",
            card_id="card-1",
            version=1,
            experiment_version="x1",
            as_of=self.t(2, "16:00:00"),
            read_at=self.t(19) if late else self.t(2, "16:00:00"),
            resolve=self.resolve,
        )
        self.protocol["question"] = {
            k: req[k]
            for k in ("request_id", "instrument_id", "card_digest", "experiment_version", "plan_sha256")
        }
        self.result = self.add(
            "experiment_result",
            "exp",
            19,
            **self.protocol["question"],
            hypothesis_id=req["plan"]["id"],
            hypothesis_version="v1",
            card_id="card-1",
            card_version=1,
            tested_plan=self.copy(req["plan"]),
            outcome="supported",
            experiment_id="run-a",
            limitations=["one window"],
            finding="observed positive rank association",
            next_step="review",
            holdout_sha256=self.pin(),
            inputs_ref="input/1",
        )
        return req["request_id"]

    def receive(self, key):
        return self.review.attach(self.db, key, "exp")

    def comparison(self, *, hundred=False):
        from test_investment_feedback import period_fixture
        from test_quant_factors import calculate, price, pool

        t = self.t
        p, records = period_fixture(decision=t(13), end=t(17))
        ids = [f"ID{i:03}" for i in range(100)] if hundred else list(self.fx.IDS)
        scored = ids[:90] if hundred else ids
        batch = calculate(
            [price(k, 101 + i, 13) for i, k in enumerate(scored)], roster=pool(ids, day=13), day=13
        )["batch"]
        records.pop(("score_batch", p["score_ref"]))
        records["universe", p["universe_ref"]].update(
            eligible=ids, ineligible=[], candidate_ids=ids, pool_sha256=batch["pool_digest"]
        )
        records["research_coverage", p["research_ref"]]["members"] = list(ids)
        for name, ref in p["result_refs"].items():
            records["period_result", ref].update(
                sample=scored, selected=scored[:2], score_sha256=batch["sha256"]
            )
        self.records.update(records)
        self.delivery = self.add(
            "score_delivery",
            p["score_ref"],
            13,
            batch=batch,
            period_id="p1",
            universe_ref=p["universe_ref"],
            decision_at=t(13),
        )
        p.update(score_sha256=batch["sha256"], pool_sha256=batch["pool_digest"])
        self.sources = ComparisonSources(self, p, ids, scored)
        self.review.research_db = self.db
        return p

    def test_holdout_to_factor_assessment(self):
        r = self.assess()
        self.assertEqual((r["status"], r["policy_effect"]), ("supported", "none"))
        self.assertEqual(r["attempts"], {"alternate": "completed", "failed": "failed", "final": "completed"})
        self.assertEqual(r, self.assess())

    def test_no_cost_claim_from_holdout(self):
        del self.validation["after_cost"]
        self.assertEqual(self.assess()["status"], "insufficient_evidence")
        self.validation["after_cost"] = "fail"
        self.assertEqual(self.assess("b")["status"], "not_supported")

    def test_scope_mismatch_has_no_policy_effect(self):
        self.validation["horizon"] = "1m"
        self.assertIn("horizon", self.assess()["gaps"])

    def test_no_promoting_tuned_final_sample(self):
        self.inputs["attempts"][-1]["tuned"] = True
        self.validation.update(holdout_sha256=self.pin(), holdout="independent_untouched")
        self.assertIn("holdout", self.assess()["gaps"])

    def test_omitted_failure_retained_as_incomplete(self):
        self.inputs["attempts"].pop(1)
        self.validation.update(holdout_sha256=self.pin(), manifest_complete=True)
        self.assertEqual(self.assess()["attempts"]["failed"], "incomplete")
        self.assertIn("attempt_manifest", self.assess()["gaps"])

    def test_unbound_or_revised_report_rejected(self):
        self.protocol["report_ref"] = "other"
        with self.assertRaises(ValueError):
            self.assess()
        self.protocol["report_ref"] = "report/1"
        self.plan["criteria_ref"] = "posthoc"
        with self.assertRaises(ValueError):
            self.assess()

    def test_validation_rejects_substitution(self):
        self.inputs["periods"][1]["rank_ic"] = "0.5"
        with self.assertRaises(ValueError):
            self.assess()

    def test_no_use_before_release_or_after_revocation(self):
        self.inputs["processed_at"] = self.t(21)
        with self.assertRaises(PermissionError):
            self.assess()
        self.inputs.pop("processed_at")
        self.assess()
        del self.records["validation_protocol", "pre/1"]
        with self.assertRaises(PermissionError):
            self.assess()

    def test_no_late_freeze_or_backdated_validation(self):
        self.protocol["received_at"] = self.t(4)
        with self.assertRaises(PermissionError):
            self.assess()
        del self.protocol["received_at"]
        self.validation["available_at"] = self.t(17)
        with self.assertRaises(ValueError):
            self.assess()

    def test_exact_question_receives_holdout(self):
        key = self.request()
        r = self.receive(key)
        self.assertEqual(r["assessment"], "supported")
        self.assertEqual(self.receive(key), r)
        self.assertEqual(r["source_digest"], contracts.digest(self.result))

    def test_experiment_preserves_failed_outcome(self):
        key = self.request()
        self.result["outcome"] = "failed"
        self.assertEqual(self.receive(key)["assessment"], "indeterminate")
        h = feedback.history(
            self.db, "card-1", as_of=self.t(20), read_at=self.t(22), authorize_read=lambda *a, **kw: True
        )
        self.assertEqual(h[0]["feedback"][0]["outcome"], "failed")

    def test_question_with_wrong_version_keeps_mismatch(self):
        key = self.request()
        self.result["experiment_version"] = "x2"
        r = self.receive(key)
        self.assertEqual(r["assessment"], "indeterminate")
        self.assertIn("experiment_version", r["mismatches"])

    def test_unbound_question_cannot_be_supported(self):
        key = self.request()
        self.protocol["question"]["card_digest"] = "wrong"
        self.assertIn("protocol_question", self.receive(key)["mismatches"])

    def test_missing_different_security_not_assigned_to_subject(self):
        from test_quant_evaluation import ev, answers, RULES

        key = self.request()
        b = self.fx.batch(13)
        l = answers(b, 13, prices=(101, 102, 103))
        self.inputs["periods"][1] = ev.evaluate_period(b, l, rules=RULES)
        self.result["holdout_sha256"] = self.pin()
        self.assertEqual(self.receive(key)["assessment"], "supported")

    def test_question_subject_not_observed(self):
        self.card["card"]["instrument_id"] = "ABSENT"
        self.assertEqual(self.receive(self.request())["assessment"], "indeterminate")

    def test_withdrawn_card_is_not_reinstated(self):
        key = self.request()
        self.card["state"] = "withdrawn"
        with self.assertRaises(PermissionError):
            self.receive(key)

    def test_evidence_change_during_save_rolls_back(self):
        key = self.request()
        original = self.resolve

        def change(kind, ref, **clocks):
            row = original(kind, ref, **clocks)
            if (
                kind == "validation_inputs"
                and self.db.execute("SELECT count(*) FROM inv_feedback_results").fetchone()[0]
            ):
                return None
            return row

        with self.assertRaises(PermissionError):
            service.ResearchReview(change, at=self.t(20), read_at=self.t(22)).attach(self.db, key, "exp")
        self.assertEqual(self.db.execute("SELECT count(*) FROM inv_feedback_results").fetchone()[0], 0)
        self.assertEqual(self.receive(key)["assessment"], "supported")

    def test_changed_outcome_cannot_replace_prior_feedback(self):
        key = self.request()
        self.receive(key)
        self.result["outcome"] = "not_supported"
        with self.assertRaises(ValueError):
            self.receive(key)

    def test_handoff_to_common_sample(self):
        p = self.comparison(hundred=True)
        r = self.review.compare(p)
        self.assertEqual(r["status"], "comparable_common_sample")
        self.assertEqual((r["coverage"]["scored"], r["coverage"]["denominator"]), (90, 100))
        self.assertEqual(r["coverage"]["missing_scores"], [f"ID{i:03}" for i in range(90, 100)])
        self.assertEqual(r["score_review"]["disposition"], "not_established")
        self.assertIn("net_return_delta", r["differences"]["quant"])

    def test_score_arrival_after_decision_cannot_enter_comparison(self):
        p = self.comparison()
        self.delivery["received_at"] = self.t(14)
        r = self.review.compare(p)
        self.assertTrue(r["coverage"]["missing_batch"])
        self.assertEqual(r["status"], "not_comparable")
        self.assertIsNone(r["score_review"])

    def test_no_substitute_from_prior_score_batch(self):
        p = self.comparison()
        del self.records["score_delivery", p["score_ref"]]
        self.records["score_batch", p["score_ref"]] = self.delivery
        r = self.review.compare(p)
        self.assertTrue(r["coverage"]["missing_batch"])
        self.assertEqual(r["status"], "not_comparable")

    def test_wrong_score_and_universe_pins(self):
        p = self.comparison()
        with self.assertRaises(ValueError):
            self.review.compare(dict(p, score_sha256="wrong"))
        with self.assertRaises(ValueError):
            self.review.compare(dict(p, pool_sha256="wrong"))

    def test_mixed_score_versions_not_comparable(self):
        p = self.comparison()
        self.records["period_result", p["result_refs"]["joint"]]["score_sha256"] = "another"
        with self.assertRaises(ValueError):
            self.review.compare(p)

    def test_no_validation_postdating_score_used_as_current_score(self):
        p = self.comparison()
        self.delivery["batch"] = self.fx.batch(20)
        with self.assertRaises(ValueError):
            self.review.compare(dict(p, score_sha256=self.delivery["batch"]["sha256"]))

    def test_universe_cannot_shrink_to_subset(self):
        p = self.comparison()
        pool = self.records["universe", p["universe_ref"]]
        pool.update(eligible=list("ABC"), candidate_ids=list("ABC"))
        with self.assertRaises(ValueError):
            self.review.compare(p)

    def test_no_compare_prior_to_decision(self):
        with self.assertRaises(ValueError):
            service.ResearchReview(self.resolve, at=self.t(12), read_at=self.t(22)).compare(self.comparison())

    def test_late_test_disclosure_cannot_be_evidence_at_decision(self):
        self.inputs["received_at"] = self.t(20)
        with self.assertRaises(ValueError):
            self.assess()

    def test_late_report_does_not_support_earlier_independent_run(self):
        self.records["factor_report", "report/1"]["processed_at"] = self.t(5)
        self.assertNotEqual(self.assess()["status"], "supported")

    def test_new_report_or_inputs_cannot_reuse_old_holdout_pin(self):
        self.inputs["attempts"][0]["value"] = "0.1"
        with self.assertRaises(ValueError):
            self.assess()

    def test_different_experiment_cannot_inherit_support(self):
        key = self.request()
        self.result["experiment_id"] = "different"
        self.assertIn("protocol_question", self.receive(key)["mismatches"])

    def test_tuned_test_cannot_confirm_hypothesis(self):
        key = self.request()
        self.inputs["attempts"][-1]["tuned"] = True
        self.result["holdout_sha256"] = self.pin()
        response = self.receive(key)
        self.assertEqual((response["outcome"], response["assessment"]), ("supported", "indeterminate"))
        self.assertIn("holdout", response["mismatches"])

    def test_unknown_subject_cannot_be_hidden_by_scored_eligibility(self):
        p = self.comparison()
        roster = self.records["universe", p["universe_ref"]]
        roster.update(unknown=["ghost"], candidate_ids=list("ABCD") + ["ghost"])
        with self.assertRaises(ValueError):
            self.review.compare(p)

    def test_no_success_on_incomplete_roster_history(self):
        from test_quant_factors import calculate, price, listing, scope, f

        p = self.comparison()
        pool = f.historical_pool(
            scope(self.fx.IDS, member_history_complete=False),
            [listing(k) for k in self.fx.IDS],
            as_of=self.t(13),
        )
        b = calculate([price(k, 101 + i, 13) for i, k in enumerate(self.fx.IDS)], roster=pool, day=13)[
            "batch"
        ]
        self.delivery["batch"] = b
        p.update(pool_sha256=b["pool_digest"], score_sha256=b["sha256"])
        self.records["universe", p["universe_ref"]]["pool_sha256"] = b["pool_digest"]
        for ref in p["result_refs"].values():
            self.records["period_result", ref]["score_sha256"] = b["sha256"]
        r = self.review.compare(p)
        self.assertEqual(r["status"], "not_comparable")
        self.assertNotIn("net_return_delta", r["differences"]["quant"])
        self.assertIn("member_history_complete", r["limitations"])

    def test_conflicting_approval_during_save_not_committed(self):
        def revise(kind, ref, **clocks):
            x = self.resolve(kind, ref, **clocks)
            if (
                kind == "factor_validation"
                and self.db.execute("SELECT count(*) FROM inv_adoption_records").fetchone()[0]
            ):
                x["calculation"] = "fail"
            return x

        with self.assertRaises(PermissionError):
            service.ResearchReview(revise, at=self.t(20), read_at=self.t(22)).assess(
                self.db, "a", policy_ref="policy/1", report_ref="report/1", validation_ref="val/1"
            )
        self.assertEqual(self.db.execute("SELECT count(*) FROM inv_adoption_records").fetchone()[0], 0)
        self.assertEqual(self.assess()["status"], "supported")

    def test_backdated_request_does_not_authorize_old_experiment(self):
        # The host registered the question only after the test. No early knowledge.
        key = self.request(late=True)
        self.assertIn("protocol_question", self.receive(key)["mismatches"])

    def test_release_after_observation_date_cannot_be_treated_as_earlier(self):
        self.validation["available_at"] = self.t(21)
        with self.assertRaises(PermissionError):
            self.assess()

    def test_wrong_card_version_type_rejected(self):
        key = self.request()
        self.card["version"] = True
        with self.assertRaises(PermissionError):
            self.receive(key)

    def test_exact_decision_time_delivery_is_usable_but_not_a_policy_approval(self):
        p = self.comparison()
        self.delivery["received_at"] = self.t(13)
        r = self.review.compare(p)
        self.assertEqual((r["coverage"]["scored"], r["coverage"]["denominator"]), (4, 4))
        self.assertEqual(r["score_review"]["checks"]["adoption"]["status"], "unverified")
        self.assertTrue(
            all(
                at.startswith("2025-01-13")
                for kind, _, at, _ in self.reads
                if kind in ("score_delivery", "universe", "research_coverage")
            )
        )


class EvidenceBridgeTests(unittest.TestCase):
    """Independently authorized receipts, fixed research annotations, no formal data."""

    def setUp(self):
        self.db = sqlite3.connect(":memory:")
        self.addCleanup(self.db.close)
        self.db.row_factory = sqlite3.Row
        service.install(self.db)
        self.sources, self.catalog, self.annotations = {}, {}, {}
        self.box = documents.build_intake(self.db, self.sources)
        self.instrument = "sec-01"
        self.calls = []
        self.windows = dict.fromkeys(("price", "volume", "expectations"),
                                     (documents.MON, documents.CLOSE))

    def add(self, item, role="macro", *, rev="r1", parent=None, at=documents.MON,
            processed=None, security="sec-01", receipt=None, original=True, data=None,
            kind=None, value="120.00", **overrides):
        name = receipt or f"{item}/{rev}"
        paper = f"internal\n{item} {value}\nend"
        defaults = dict(
            macro=("official_indicator", dict(topic=item, value=value, unit="percent",
                period=["2024-10-01", "2024-12-31"])),
            industry=("release", dict(region="US", product="copper", basis="net", metric=item,
                period=["2024-10-01", "2024-12-31"], value=value, unit="tonnes")),
            company=("filing", dict(instrument_id=security, topic="customers", claim_key="share",
                basis="reported", period=["2024-10-01", "2024-12-31"], value=value, unit="percent")),
            event=("filing", dict(instrument_id=security, occurred_at=documents.OPEN, precision="minute")),
            observation=("observation", dict(instrument_id=security, measure=item, observed_at=at,
                value=value, unit="price", currency="USD")))
        cat, facts = defaults[role]
        attrs = dict(security_id=security, announcement_id=item, document_id=item, revision_id=rev,
                     relation="revision" if parent else "initial", previous_revision=parent,
                     published_at=at, received_at=at, available_at=at, processed_at=processed or at)
        src = self.sources[name] = documents.source(name, paper, **(attrs | overrides))
        key = self.box.freeze(name, paper if original else None)["evidence_id"]
        self.catalog[item] = (security, service.intake._family(self.box.evidence(key)["source"]), role)
        self.annotations[item, key, src.excerpt_sha256] = (kind or cat, facts if data is None else data)
        return key

    def extract(self, item, key, sha):
        self.calls.append((item, key, sha))
        return self.annotations.get((item, key, sha))

    def bridge(self, at=documents.CLOSE, *, read_at=documents.LATER, mode="replay", **options):
        return service.ResearchEvidence(self.box, instrument_id=self.instrument, at=at, read_at=read_at,
            mode=mode, **(dict(catalog=lambda: self.catalog, project=self.extract) | options))

    def correction(self, item, role="macro", **kw):
        return self.add(item, role, at=documents.TUE, rev="r2", parent="r1", value="102.00", **kw)

    def event(self, snapshot="view-1", *, at=documents.CLOSE, **kw):
        return self.bridge(at).event(snapshot, "news", windows=self.windows, benchmark_id="index", **kw)

    def test_macro_pinned_correction(self):
        first = self.add("rates")
        self.correction("rates")
        monday = self.bridge().macro("Q", [("rates", "r1")])
        self.assertEqual(monday["facts"][0]["value"], "120.00")
        self.assertEqual(monday["facts"][0]["evidence"]["receipt_id"], "rates/r1")
        self.assertEqual(self.calls[0][:2], ("rates", first))
        tue = self.bridge(documents.TUE)
        self.assertFalse(tue.macro("Q", [("rates", "r1")])["facts"])
        self.assertEqual(tue.macro("Q", [("rates", "r2")])["facts"][0]["value"], "102.00")

    def test_late_read_reconstruction_is_not_a_replay(self):
        self.add("rates", processed=documents.TUE)
        self.assertEqual(self.bridge().macro("Q", [("rates", "r1")])["status"], "missing_data")
        self.assertEqual(self.calls, [])
        allowed = self.bridge(mode="research").macro("Q", [("rates", "r1")])
        self.assertEqual((allowed["mode"], len(allowed["facts"])), ("research", 1))
        early = self.bridge(mode="research", read_at=documents.CLOSE)
        self.assertFalse(early.macro("Q", [("rates", "r1")])["facts"])

    def test_ambiguous_family_does_not_fall_back(self):
        self.add("rates")
        self.correction("rates")
        self.add("rates", rev="fork", parent="r1", at=documents.TUE)
        self.assertFalse(self.bridge(documents.LATER).macro("Q", [("rates", "r1")])["facts"])
        self.assertFalse(self.calls)

    def test_unrelated_revocation_isolated(self):
        self.add("a")
        self.add("b")
        del self.sources["a/r1"]
        out = self.bridge().macro("Q", [("a", "r1"), ("b", "r1")])
        self.assertEqual([f["topic"] for f in out["facts"]], ["b"])
        self.assertTrue(out["gaps"])
        self.assertEqual({k[0] for k in self.calls}, {"b"})

    def test_no_fallback_after_permission_loss(self):
        self.add("rates")
        self.correction("rates")
        del self.sources["rates/r2"]
        self.assertFalse(self.bridge(documents.TUE).macro("Q", [("rates", "r1")])["facts"])
        self.assertEqual(self.calls, [])

    def test_reference_only_not_extracted(self):
        self.add("rates", retention="reference")
        self.assertFalse(self.bridge().macro("Q", [("rates", "r1")])["facts"])
        self.assertEqual(self.calls, [])

    def test_missing_document_blocks_predecessor(self):
        self.add("rates")
        self.correction("rates", original=False)
        self.assertFalse(self.bridge(documents.TUE).macro("Q", [("rates", "r1")])["facts"])

    def test_industry_revision_separates_scopes(self):
        self.add("demand", "industry")
        self.add("supply", "industry")
        self.correction("supply", "industry", data=dict(region="UK", product="copper", basis="net",
            metric="supply", period=["2024-10-01", "2024-12-31"], value="2", unit="tonnes"))
        out = self.bridge(documents.TUE).industry("mining", [("supply", "r2"), ("demand", "r1")],
                                                 valid_until=documents.LATER)
        self.assertEqual(len(out["slices"]), 2)
        self.assertIn("incomparable_slices", [g["reason"] for g in out["gaps"]])

    def test_no_duplicate_receipt_count(self):
        self.add("supply", "industry")
        self.add("supply", "industry", receipt="also")
        out = self.bridge().industry("I", [("supply", "r1")] * 2, valid_until=documents.TUE)
        self.assertEqual(len(out["slices"][0]["facts"]), 1)

    def test_company_preserves_conflict(self):
        self.add("annual", "company")
        self.add("ad", "company", kind="publicity", value="76.00")
        out = self.bridge().company([("annual", "r1"), ("ad", "r1")])
        self.assertEqual((out["status"], len(out["conflicts"])), ("conflict", 1))

    def test_company_cannot_use_another_subject(self):
        self.add("annual", "company", security="other")
        self.assertFalse(self.bridge().company([("annual", "r1")])["key_claims"])
        self.assertFalse(self.calls)

    def test_no_uncited_fallback_after_annotation_loss(self):
        self.add("annual", "company")
        self.correction("annual", "company")
        self.annotations = {k: v for k, v in self.annotations.items() if v[1]["value"] != "102.00"}
        out = self.bridge(documents.TUE).company([("annual", "r1")])
        self.assertEqual(out["status"], "missing_data")

    def test_same_day_events_and_later_revision(self):
        self.add("news", "event")
        self.add("merger", "event")
        self.correction("news", "event")
        a = self.event()
        b = self.event("new", at=documents.TUE)
        self.assertEqual([e["id"] for e in a["events"]], ["news", "merger"])
        self.assertIn("contemporaneous_events", a["limitations"])
        self.assertEqual(a["events"], b["events"])
        self.assertFalse(a["revisions"])
        self.assertEqual(b["revisions"][0]["publication_in_windows"], [])
        self.assertEqual(service.context.read_snapshot(self.db, "event", "view-1"), a)

    def test_event_receipt_and_benchmark_scope(self):
        self.add("news", "event")
        self.add("price", "observation", at=documents.OPEN)
        self.add("benchmark", "observation", security="index", at=documents.OPEN)
        a = self.event(observations=[("price", "r1"), ("benchmark", "r1")])
        self.assertEqual(a["observations"]["benchmark"][0]["evidence"]["receipt_id"], "benchmark/r1")
        self.assertEqual(a["observations"]["price"][0]["value"], "120.00")

    def test_event_snapshot_idempotent_and_not_replaceable(self):
        self.add("news", "event")
        original = self.event()
        self.assertEqual(original, self.event())
        self.add("merger", "event")
        with self.assertRaisesRegex(ValueError, "snapshot identity conflict"):
            self.event()
        self.assertEqual(service.context.read_snapshot(self.db, "event", "view-1"), original)

    def test_event_revocation_before_commit(self):
        self.add("news", "event")
        freeze = service.context._freeze

        def revoke(*a):
            saved = freeze(*a)
            self.sources.clear()
            return saved

        with patch.object(service.context, "_freeze", revoke), self.assertRaises(PermissionError):
            self.event()
        self.assertIsNone(service.context.read_snapshot(self.db, "event", "view-1"))
        self.assertEqual(self.db.execute("SELECT count(*) FROM inv_intake_evidence").fetchone()[0], 1)

    def test_event_role_cannot_be_forged_by_arguments(self):
        self.add("news", "company")
        self.assertEqual(self.event()["status"], "missing_data")
        self.assertFalse(self.calls)

    def claim(self):
        keys = [self.add("sales", "company"), self.add("risks", "company")]
        self.extract_fact = lambda k, h: dict(kind="fact") if ("sales" if k == keys[0] else "risks", k, h) in self.annotations else None
        resolve = service.evidence_reader(self.box, instrument_id=self.instrument, at=documents.CLOSE,
                                          read_at=documents.LATER, extract=self.extract_fact)
        refs = [dict(id=k, sha256=contracts.digest(resolve(k))) for k in keys]
        return dict(instrument_id=self.instrument, support=refs[:1], against=refs[1:],
                    alternatives=["订单提前"], invalidation_rule="后续披露不符")

    def test_two_sided_reasoning_uses_frozen_evidence(self):
        claim = self.claim()
        out = self.bridge().reason(claim, extract=self.extract_fact)
        self.assertEqual((len(out["facts"]), out["gaps"]), (2, []))

    def test_revised_counterevidence_cannot_disappear_silently(self):
        claim = self.claim()
        self.correction("risks", "company")
        out = self.bridge(documents.TUE).reason(claim, extract=self.extract_fact)
        self.assertIn("one_sided:against", out["gaps"])
        self.assertEqual(out["against"], [])

    def test_no_backfill_into_judgment(self):
        claim = self.claim()
        with self.assertRaises(ValueError):
            self.bridge(mode="research").reason(claim, extract=self.extract_fact)

    def test_reasoning_rechecks_rights_across_both_sides(self):
        claim = self.claim()
        def revoke(k, h):
            if k == claim["against"][0]["id"]:
                self.sources.pop("sales/r1", None)
            return self.extract_fact(k, h)
        with self.assertRaises(PermissionError):
            self.bridge().reason(claim, extract=revoke)

    def test_future_companion_never_changes_original_or_leaks_name(self):
        self.add("news", "event")
        original = self.event()
        self.add("secret", "event", at=documents.TUE)
        self.assertEqual(self.event(), original)
        self.assertNotIn("secret", json.dumps(self.event("second")))

    def test_excluded_companion_shows_only_opaque_gap(self):
        self.add("news", "event")
        self.add("classified", "event")
        del self.sources["classified/r1"]
        out = self.event()
        self.assertNotIn("classified", json.dumps(out))
        self.assertIn("companion_evidence_unverified", out["limitations"])

    def test_observation_cannot_replace_primary_event(self):
        self.add("news", "observation")
        self.assertEqual(self.event()["status"], "missing_data")
        self.assertFalse(self.calls)

    def test_primary_cannot_be_a_measured_return(self):
        self.add("news", "event")
        with self.assertRaises(ValueError):
            self.event(observations=[("news", "r1")])
        self.assertIsNone(service.context.read_snapshot(self.db, "event", "view-1"))

    def test_no_event_commit_outside_host_transaction(self):
        self.add("news", "event")
        self.db.commit()
        with self.assertRaisesRegex(ValueError, "transaction"):
            self.event()
        self.assertFalse(self.db.in_transaction)
        self.assertIsNone(service.context.read_snapshot(self.db, "event", "view-1"))

    def test_event_alias_cannot_manufacture_a_second_announcement(self):
        self.add("news", "event")
        self.catalog["alias"] = self.catalog["news"]
        for (_, key, pin), data in list(self.annotations.items()):
            self.annotations["alias", key, pin] = data
        out = self.event()
        self.assertEqual([x["id"] for x in out["events"]], ["news"])
        self.assertNotIn("contemporaneous_events", out["limitations"])

    def test_older_version_cannot_omit_excerpt_only_rights(self):
        self.add("annual", "company", retention="excerpt")
        out = self.bridge().company([("annual", "r1")])
        original = out["key_claims"][0]["evidence"]
        self.assertEqual(original["excerpt"], "annual 120.00")
        self.assertNotIn("internal", json.dumps(out))
        self.assertEqual(original["source_clocks"]["published_at"], documents.MON)

    def test_conflicting_duplicate_projection_rejected(self):
        self.add("demand", "industry")
        second = self.add("demand", "industry", receipt="another")
        self.annotations["demand", second, self.sources["another"].excerpt_sha256][1]["value"] = "222"
        with self.assertRaises(ValueError):
            self.bridge().industry("I", [("demand", "r1")], valid_until=documents.TUE)

    def test_wrong_security_in_extracted_data_rejected(self):
        self.add("annual", "company", data={"instrument_id": "other"})
        with self.assertRaises(ValueError):
            self.bridge().company([("annual", "r1")])

    def test_catalog_changed_during_extraction_rolled_back(self):
        self.add("news", "event")
        def substitute(*a):
            self.catalog.clear()
            return self.extract(*a)
        with self.assertRaises(PermissionError):
            self.bridge(project=substitute).event("v", "news", windows=self.windows, benchmark_id="index")
        self.assertIsNone(service.context.read_snapshot(self.db, "event", "v"))

    def test_industry_authorization_lost_during_extraction(self):
        self.add("demand", "industry")
        def withdraw(*a):
            self.sources.clear()
            return self.extract(*a)
        with self.assertRaises(PermissionError):
            self.bridge(project=withdraw).industry("I", [("demand", "r1")], valid_until=documents.TUE)

    def test_company_fork_blocks_affected_family_only(self):
        self.add("annual", "company")
        self.add("annual", "company", rev="fork")
        self.add("other", "company")
        out = self.bridge().company([("annual", "r1"), ("other", "r1")])
        self.assertEqual([x["evidence"]["id"] for x in out["key_claims"]], ["other"])
        self.assertTrue(out["gaps"])

    def test_two_sided_claim_cannot_cross_instruments(self):
        claim = self.claim()
        claim["instrument_id"] = "other"
        with self.assertRaises(ValueError):
            self.bridge().reason(claim, extract=self.extract_fact)

    def test_tampered_source_not_silently_skipped(self):
        self.add("news", "event")
        self.db.execute("UPDATE inv_intake_evidence SET digest='tampered'")
        with self.assertRaisesRegex(ValueError, "integrity"):
            self.event()
        self.assertIsNone(service.context.read_snapshot(self.db, "event", "view-1"))


class PolicyBridgeTests(unittest.TestCase):
    """Only synthetic confirmations. No orders, allocations or real comparisons."""

    def setUp(self):
        import test_investment_views as ex
        from test_investment_adoption import AdoptionTests

        self.ex = ex
        self.f = cfg.InvestmentPolicyTests()
        self.a = AdoptionTests()
        for fixture in (self.f, self.a):
            fixture.setUp()
            self.addCleanup(fixture.doCleanups)
        self.db = self.f.db
        self.db.row_factory = sqlite3.Row
        self.db.execute("BEGIN")
        service.install(self.db)
        self.f.principle()
        self.draft = self.f.prepared(principles=[("cash", 1)])
        self.f.decision(self.draft)
        self.ref = dict(source="policy/pf", version=self.draft["sha256"], locator="decision/1",
                        available_at=cfg.T2, effective_at=cfg.T2, read_at=cfg.T2, status="effective")
        service.views.register_view(
            self.db, "v", 1, instrument_id="security-A", direction="bullish", original="观点",
            source=ex.SOURCE, available_at=cfg.T2, recorded_at=cfg.T2, horizon="one period",
            expires_at=cfg.T5, reason="disclosed", uncertainty="test",
            evidence=[ex.evidence(available_at=cfg.T2, read_at=cfg.T2)])

    def withdraw(self):
        self.f.decision(self.draft, ref="cancel", action="withdraw", at=cfg.T4)

    def fusion(self, t, **fields):
        return service.views.fusion_handoff(
            self.db, ["v"], mode="replay", cutoff=t, method="equal_long_short",
            strategies=[dict(s, available_at=cfg.T2, read_at=cfg.T2) for s in self.ex.strategy_refs()],
            policy_ref=self.ref | fields)

    def freeze(self, t=cfg.T3, at=None, key="compare", **fields):
        def cached(kind, ref, **clocks):
            return dict(self.ref, source_ref=ref) | fields
        return service.adoption.freeze_comparison(
            self.db, key, policy_ref=self.draft["sha256"], rules=self.a.rules, basis=self.a.basis,
            as_of=t, read_at=at or t, resolve=cached)

    def classify(self, t, recorded=None):
        return service.views.classify_statement(
            self.db, "label", 1, original="必须控制回撤", source=self.ex.SOURCE, context="政策",
            scope=self.ex.SCOPE, policy_ref=self.ref, available_at=t, recorded_at=recorded or t)

    def journal(self, t, **fields):
        return service.views.append_journal(
            self.db, "entry", 1, decision_at=t, recorded_at=cfg.T5, source=self.ex.SOURCE,
            original="保留现金", system_opinion="wait", user_decision="wait", decision="no_trade",
            no_trade_reason="现金要求", policy_ref=self.ref | fields)

    def test_cached_policy_after_withdrawal_cannot_freeze(self):
        self.withdraw()
        with self.assertRaisesRegex(ValueError, "effective policy"):
            self.freeze(cfg.T4)
        self.assertIsNone(self.db.execute("SELECT 1 FROM inv_adoption_records").fetchone())

    def test_earlier_as_of_cannot_backdate_new_registration(self):
        self.withdraw()
        with self.assertRaisesRegex(ValueError, "effective policy"):
            self.freeze(cfg.T3, cfg.T5)

    def test_cached_policy_after_withdrawal_cannot_suggest(self):
        self.withdraw()
        self.assertIsNone(self.fusion(cfg.T4)["suggestion"])

    def test_explicit_revoke_and_cached_ref_agree(self):
        self.withdraw()
        self.assertEqual(self.fusion(cfg.T4), self.fusion(cfg.T4, withdrawn_at=cfg.T4))

    def test_exact_utc_boundary_and_preceding_instant(self):
        self.withdraw()
        before = self.fusion("2024-01-02T14:39:59.999999+00:00")
        self.assertEqual(before["suggestion"]["policy_check"], "pending")
        self.assertEqual(before["handoff"]["target_status"], "NO_TARGET")
        self.assertIsNone(self.fusion("2024-01-02T14:40:00+00:00")["handoff"]["policy_ref"])

    def test_new_draft_does_not_supersede_old_until_confirmed(self):
        replacement = self.f.draft(3, recorded_at=cfg.T3)
        self.f.decision(replacement, ref="confirm-2", at=cfg.T4)
        self.assertIsNotNone(self.fusion(cfg.T3)["suggestion"])
        self.assertIsNone(self.fusion(cfg.T4)["suggestion"])

    def test_replaced_config_not_reusable_in_comparison(self):
        replacement = self.f.draft(3, recorded_at=cfg.T3)
        self.f.decision(replacement, ref="confirm-2", at=cfg.T4)
        with self.assertRaisesRegex(ValueError, "effective policy"):
            self.freeze(cfg.T4)

    def test_withdrawn_policy_not_a_new_hard_constraint(self):
        self.withdraw()
        tag = self.classify(cfg.T4)
        self.assertEqual(tag["category"], "needs_confirmation")
        self.assertTrue(tag["questions"])
        self.assertIsNone(tag["policy_ref"])
        self.assertEqual(tag["original"], "必须控制回撤")

    def test_backdated_label_cannot_reuse_withdrawn_policy(self):
        self.withdraw()
        self.assertEqual(self.classify(cfg.T3, cfg.T5)["category"], "needs_confirmation")

    def test_label_binds_to_confirmed_principle_and_goal_not_latest(self):
        self.f.principle(2, recorded_at=cfg.T3, interpretation="新的解释")
        label = self.classify(cfg.T3)
        self.assertEqual(label["category"], "constraint")
        self.assertEqual(label["policy_ref"]["version"], self.draft["sha256"])
        self.assertEqual(label["policy_ref"]["locator"], "fixed-confirm-1")

    def test_wrong_portfolio_ref_cannot_substitute(self):
        self.assertIsNone(self.fusion(cfg.T3, source="policy/other")["suggestion"])

    def test_wrong_account_cannot_substitute(self):
        with self.assertRaisesRegex(ValueError, "effective policy"):
            self.freeze(account_id="acct-B")

    def test_unconfirmed_version_not_authorized_by_cached_status(self):
        proposal = self.f.draft(3, recorded_at=cfg.T3)
        self.assertIsNone(self.fusion(cfg.T3, version=proposal["sha256"])["suggestion"])

    def test_different_version_in_resolver_cannot_replace_requested_one(self):
        with self.assertRaisesRegex(ValueError, "effective policy"):
            self.freeze(version="0" * 64)

    def test_no_local_policy_fallback_to_unregistered_reference(self):
        self.assertIsNone(self.fusion(cfg.T3, source="fixture://policy", version="V1")["suggestion"])

    def test_missing_goal_cannot_be_used_for_comparison(self):
        self.db.execute("DELETE FROM inv_policy_record WHERE kind='goal'")
        with self.assertRaises(ValueError):
            self.freeze()

    def test_invalid_principle_digest_fails_before_commit(self):
        self.db.execute("UPDATE inv_policy_record SET body='{}' WHERE kind='principle'")
        with self.assertRaises(ValueError):
            self.classify(cfg.T3)
        self.assertEqual(service.views.history(self.db, "classification", "label", cutoff=cfg.T3), [])

    def test_history_records_original_policy_when_backfilled(self):
        self.withdraw()
        item = self.journal(cfg.T3)
        self.assertTrue(item["is_backfill"])
        self.assertEqual(item["policy_ref"]["version"], self.draft["sha256"])
        self.assertEqual(item["policy_ref"]["locator"], "fixed-confirm-1")

    def test_journal_cannot_claim_digest_after_withdrawal(self):
        self.withdraw()
        with self.assertRaisesRegex(ValueError, "effective policy"):
            self.journal(cfg.T4)

    def test_replay_prior_decision_never_uses_later_read(self):
        with self.assertRaisesRegex(ValueError, "effective policy"):
            self.journal(cfg.T3, read_at=cfg.T5)

    def test_interrupted_insert_rolls_back_only_comparison(self):
        self.db.execute("""CREATE TEMP TRIGGER lose_source AFTER INSERT ON inv_adoption_records
                         BEGIN DELETE FROM inv_policy_record WHERE kind='policy'; END""")
        with self.assertRaisesRegex(ValueError, "effective policy"):
            self.freeze()
        self.assertTrue(self.db.in_transaction)
        self.assertEqual(self.f.state()["configuration"]["sha256"], self.draft["sha256"])
        self.assertIsNone(self.db.execute("SELECT 1 FROM inv_adoption_records").fetchone())

    def test_original_freeze_remains_idempotent_but_new_id_not_allowed(self):
        first = self.freeze()
        self.withdraw()
        self.assertEqual(first, self.freeze(cfg.T3, cfg.T5))
        with self.assertRaisesRegex(ValueError, "effective policy"):
            self.freeze(cfg.T3, cfg.T5, "new")

    def test_confirmation_cannot_be_claimed_known_before_decision(self):
        self.assertIsNone(self.fusion(cfg.T3, read_at=cfg.T1)["suggestion"])

    def test_future_read_clock_cannot_support_an_earlier_freeze(self):
        with self.assertRaisesRegex(ValueError, "effective policy"):
            self.freeze(read_at=cfg.T5)

    def test_previously_expired_comparison_cannot_be_backfilled(self):
        new = self.f.draft(3, recorded_at=cfg.T3, expires_at=cfg.T5)
        self.f.decision(new, ref="confirm-2", at=cfg.T4)
        self.draft = new
        self.ref.update(version=new["sha256"], available_at=cfg.T4, effective_at=cfg.T4, read_at=cfg.T4)
        self.assertIsNotNone(self.fusion(cfg.T4)["suggestion"])
        with self.assertRaisesRegex(ValueError, "effective policy"):
            self.freeze(cfg.T4, cfg.T5)

    def test_mixed_confirmation_claim_not_authority(self):
        with self.assertRaisesRegex(ValueError, "effective policy"):
            self.freeze(confirmation_ref="other-approval")

    def test_no_effective_time_substitution(self):
        with self.assertRaisesRegex(ValueError, "effective policy"):
            self.freeze(effective_at=cfg.T0)

    def test_tampered_draft_cannot_use_another_confirmation(self):
        import hashlib
        body = dict(self.draft)
        del body["sha256"]
        body["budget"] = "3001"
        raw = json.dumps(body, ensure_ascii=False, sort_keys=True, separators=(",", ":"))
        pin = hashlib.sha256(raw.encode()).hexdigest()
        self.db.execute("UPDATE inv_policy_record SET body=?,digest=? WHERE kind='policy' AND revision=1",
                        (raw, pin))
        with self.assertRaisesRegex(ValueError, "confirmation"):
            self.fusion(cfg.T3, version=pin)

    def test_lost_registry_does_not_make_local_digest_external(self):
        self.db.execute("DROP TABLE inv_policy_record")
        self.assertIsNone(self.fusion(cfg.T3)["suggestion"])
        with self.assertRaisesRegex(ValueError, "effective policy"):
            self.freeze()

    def test_registered_but_empty_registry_fails_closed(self):
        self.db.execute("DELETE FROM inv_policy_record")
        self.assertIsNone(self.fusion(cfg.T3, version="V1", source="fixture://policy")["suggestion"])

    def test_withdrawn_digest_cannot_be_used_for_factor_assessment(self):
        self.withdraw()
        pin = self.draft["sha256"]

        def resolver(kind, key, **clocks):
            if kind == "policy":
                return dict(self.ref, source_ref=key, rule=dict(self.a.scope, cost_model_ref="cost/v1"))
            return None

        result = service.adoption.assess_factor(
            self.db, "check", policy_ref=pin, report_ref="none", as_of=cfg.T4, read_at=cfg.T5,
            resolve=resolver)
        self.assertIn("missing_effective_policy", result["gaps"])

    def test_explicit_expiry_at_write_not_overruled_by_active_registry(self):
        with self.assertRaisesRegex(ValueError, "effective policy"):
            self.freeze(at=cfg.T5, expires_at=cfg.T5)

    def test_no_insert_attempt_for_known_revocation(self):
        self.withdraw()
        seen = []
        self.db.create_function("attempted", 0, lambda: seen.append(True))
        self.db.execute("""CREATE TEMP TRIGGER observed BEFORE INSERT ON inv_adoption_records
                         BEGIN SELECT attempted(); END""")
        with self.assertRaisesRegex(ValueError, "effective policy"):
            self.freeze(cfg.T4)
        self.assertEqual(seen, [])


class RuleBridgeTests(unittest.TestCase):
    """Personal rules are proposed experiments. No strategy is run."""

    def setUp(self):
        self.host = PolicyBridgeTests()
        self.host.setUp()
        self.addCleanup(self.host.doCleanups)
        self.db, self.ex = self.host.db, self.host.ex

    @staticmethod
    def pin(item):
        return dict(record_id=item["record_id"], version=item["version"], sha256=contracts.digest(item))

    def label(self, version=1, at=cfg.T2, text="必须控制回撤", **kwargs):
        return service.views.classify_statement(
            self.db, "max-loss", version, original=text, context="政策", scope=self.ex.SCOPE,
            source=self.ex.SOURCE, available_at=at, recorded_at=at, policy_ref=self.host.ref, **kwargs)

    def save(self, label, path="value", version=1, at=cfg.T3, recorded=None, form=None, key=None):
        return service.views.register_rule(
            self.db, key or path, version, format_="form", original=form or self.ex.rule_form(),
            source=self.ex.SOURCE, available_at=at, recorded_at=recorded or at,
            classification_ref=self.pin(label), path=path)

    def both(self):
        label = self.label()
        return label, self.save(label), self.save(label, "short_term")

    def fuse(self, *rules, at=cfg.T3, **options):
        return service.views.fusion_handoff(
            self.db, ["v"], mode="replay", cutoff=at, method="equal_long_short",
            policy_ref=self.host.ref, rule_refs=[self.pin(r) for r in rules], **options)

    def withdraw(self, t=cfg.T4):
        return service.views.withdraw_rule(
            self.db, "value", 2, source=self.ex.SOURCE, reason="停止研究",
            available_at=t, recorded_at=t)

    def test_bound_rule_preserves_category_and_exact_source(self):
        label = self.label(text="希望尽量保留现金")
        rule = self.save(label)
        self.assertEqual(rule["classification_ref"], self.pin(label))
        self.assertEqual(rule["category"], "preference")
        self.assertEqual(rule["policy_ref"], label["policy_ref"])
        self.assertEqual(rule["status"], "draft")

    def test_complete_pair_reaches_proposal_only(self):
        label, left, right = self.both()
        result = self.fuse(left, right)
        self.assertEqual(result["status"], "experiment_suggestion")
        self.assertEqual(result["suggestion"]["policy_check"], "pending")
        self.assertEqual(result["handoff"]["target_status"], "NO_TARGET")
        refs = result["handoff"]["strategies"]
        self.assertEqual([r["rule_ref"] for r in refs], [self.pin(left), self.pin(right)])
        self.assertTrue(all(r["classification_ref"] == self.pin(label) for r in refs))

    def test_revised_rule_does_not_replace_an_earlier_decision(self):
        label, left, right = self.both()
        revised = self.save(label, version=2, at=cfg.T4, form=self.ex.rule_form(trigger="price < 8 USD"))
        self.assertIsNone(self.fuse(revised, right)["suggestion"])
        self.assertIsNotNone(self.fuse(left, right)["suggestion"])
        self.assertIsNone(self.fuse(left, right, at=cfg.T4)["suggestion"])
        self.assertIsNotNone(self.fuse(revised, right, at=cfg.T4)["suggestion"])

    def test_ambiguous_classification_not_adopted(self):
        label = self.label(text="是否必须控制回撤？")
        with self.assertRaises(ValueError):
            self.save(label)
        self.assertFalse(service.views.history(self.db, "rule", "value", cutoff=cfg.T4))

    def test_scope_mismatch_rejected(self):
        with self.assertRaises(ValueError):
            self.save(self.label(), form=self.ex.rule_form(scope="ETF"))

    def test_rule_unobservable_is_retained_for_clarification_only(self):
        label, left, right = self.both()
        ambiguous = self.save(label, version=2, at=cfg.T4, form=self.ex.rule_form(trigger="表现好就买"))
        self.assertEqual(ambiguous["status"], "needs_detail")
        for rule in (left, ambiguous):
            result = self.fuse(rule, right, at=cfg.T4)
            self.assertIsNone(result["suggestion"])
            self.assertEqual(result["handoff"]["strategies"], [])
            self.assertTrue(result["excluded"])

    def test_revised_intent_retires_preceding_rules(self):
        label, left, right = self.both()
        self.label(2, cfg.T4, "希望尽量保留现金")
        self.assertIsNone(self.fuse(left, right, at=cfg.T4)["suggestion"])
        self.assertIsNotNone(self.fuse(left, right)["suggestion"])
        with self.assertRaises(ValueError):
            self.save(label, version=2, at=cfg.T4)

    def test_backfilled_rule_cannot_skip_classification_change(self):
        label = self.label()
        self.label(2, cfg.T4, "是否必须控制回撤？")
        with self.assertRaises(ValueError):
            self.save(label, recorded=cfg.T5)

    def test_future_label_cannot_be_bound(self):
        with self.assertRaises(ValueError):
            self.save(self.label(at=cfg.T4))

    def test_mutated_original_cannot_change_stored_classification(self):
        label = self.label()
        label["original"] = "希望降低风险"
        with self.assertRaises(ValueError):
            self.save(label)

    def test_older_policy_version_cannot_supply_local_rules(self):
        label, left, right = self.both()
        self.host.withdraw()
        self.assertIsNone(self.fuse(left, right, at=cfg.T4)["suggestion"])
        with self.assertRaises(ValueError):
            self.save(label, version=2, at=cfg.T4)

    def test_backfilled_registration_not_visible_before_read(self):
        label = self.label()
        left, right = self.save(label, recorded=cfg.T4), self.save(label, "short_term")
        self.assertIsNone(self.fuse(left, right)["suggestion"])
        self.assertIsNotNone(self.fuse(left, right, at=cfg.T4)["suggestion"])

    def test_retracted_rule_cannot_fall_back_to_preceding_revision(self):
        _, left, right = self.both()
        cancelled = self.withdraw()
        self.assertEqual(self.withdraw(), cancelled)
        self.assertEqual(cancelled["status"], "withdrawn")
        self.assertIsNotNone(self.fuse(left, right)["suggestion"])
        self.assertIsNone(self.fuse(left, right, at=cfg.T4)["suggestion"])
        self.assertIsNone(self.fuse(cancelled, right, at=cfg.T4)["suggestion"])

    def test_compare_rechecks_withdrawal(self):
        self.both()
        self.withdraw()
        result = service.views.compare_rule(
            self.db, "value", "trigger", dict(field="price", value="5", unit="USD",
            available_at=cfg.T2, read_at=cfg.T2), cutoff=cfg.T4, mode="replay")
        self.assertIsNone(result["matched"])
        self.assertEqual(result["status"], "withdrawn")

    def test_unbound_revision_cannot_remove_previous_requirements(self):
        self.both()
        with self.assertRaises(ValueError):
            service.views.register_rule(self.db, "value", 2, format_="form", original=self.ex.rule_form(),
                                        source=self.ex.SOURCE, available_at=cfg.T4, recorded_at=cfg.T4)

    def test_external_references_cannot_replace_local_policy_rules(self):
        self.both()
        self.assertIsNone(self.host.fusion(cfg.T3)["suggestion"])

    def test_mixing_external_and_registered_rules_rejected(self):
        _, left, right = self.both()
        with self.assertRaises(ValueError):
            self.fuse(left, right, strategies=self.ex.strategy_refs())

    def test_duplicate_path_cannot_create_pair(self):
        label, left, _ = self.both()
        other = self.save(label, key="long-other")
        self.assertIsNone(self.fuse(left, other)["suggestion"])
        self.assertIsNone(self.fuse(left, left)["suggestion"])

    def test_modified_rule_payload_rejected(self):
        _, left, right = self.both()
        left["fields"]["trigger"]["value"] = "11"
        self.assertIsNone(self.fuse(left, right)["suggestion"])

    def test_wrong_revision_type_is_not_equivalent(self):
        _, left, right = self.both()
        left["version"] = True
        self.assertIsNone(self.fuse(left, right)["suggestion"])

    def test_same_request_is_idempotent_and_edited_retry_rejected(self):
        label = self.label()
        rule = self.save(label)
        self.assertEqual(rule, self.save(label))
        with self.assertRaises(ValueError):
            self.save(label, form=self.ex.rule_form(trigger="price <= 9 USD"))
        self.assertEqual(service.views.history(self.db, "rule", "value", cutoff=cfg.T4), [rule])

    def test_classification_lost_during_registration_is_rolled_back(self):
        label = self.label()
        self.db.execute("""CREATE TEMP TRIGGER lose_label AFTER INSERT ON inv_views_records
                         WHEN new.kind='rule' BEGIN DELETE FROM inv_views_records
                         WHERE kind='classification'; END""")
        with self.assertRaises(ValueError):
            self.save(label)
        self.assertEqual(service.views.history(self.db, "classification", "max-loss", cutoff=cfg.T3), [label])
        self.assertEqual(service.views.history(self.db, "rule", "value", cutoff=cfg.T3), [])
        self.assertTrue(self.db.in_transaction)

    def test_current_rule_compares_same_numeric_boundary(self):
        self.both()
        for value, expected in [("10.49", True), ("10.50", True), ("10.51", False)]:
            result = service.views.compare_rule(
                self.db, "value", "trigger", dict(field="price", unit="USD", value=value,
                available_at=cfg.T3, read_at=cfg.T3), cutoff=cfg.T3, mode="replay")
            self.assertIs(result["matched"], expected)

    def test_intent_change_blocks_old_comparison(self):
        self.both()
        self.label(2, cfg.T4, "是否必须控制回撤？")
        result = service.views.compare_rule(
            self.db, "value", "trigger", dict(field="price", unit="USD", value="1",
            available_at=cfg.T3, read_at=cfg.T3), cutoff=cfg.T4, mode="replay")
        self.assertEqual(result["status"], "unverified_rule")
        self.assertIsNone(result["matched"])

    def test_late_correction_never_hides_previously_observable_rule(self):
        label, left, right = self.both()
        self.save(label, version=2, at=cfg.T3, recorded=cfg.T4, form=self.ex.rule_form(trigger="price < 8 USD"))
        value = dict(field="price", unit="USD", value="10", available_at=cfg.T2, read_at=cfg.T2)
        early = service.views.compare_rule(self.db, "value", "trigger", value, cutoff=cfg.T3)
        self.assertIs(early["matched"], True)
        self.assertEqual(early["version"], 1)
        self.assertIsNotNone(self.fuse(left, right)["suggestion"])

    def test_earlier_reference_does_not_see_future_withdrawal(self):
        _, left, right = self.both()
        self.withdraw()
        self.assertIsNotNone(self.fuse(left, right, at="2024-01-02T14:39:59.999999+00:00")["suggestion"])
        self.assertIsNone(self.fuse(left, right, at="2024-01-02T14:40:00+00:00")["suggestion"])

    def test_rule_stream_cannot_switch_paths(self):
        label, _, _ = self.both()
        with self.assertRaises(ValueError):
            self.save(label, path="short_term", key="value", version=2, at=cfg.T4)

    def test_undetermined_must_not_be_promoted_by_rehashing(self):
        _, left, right = self.both()
        row = self.db.execute("SELECT payload FROM inv_views_records WHERE kind='rule' AND record_id='value'").fetchone()
        body = json.loads(row[0])
        body["original"]["trigger"] = "表现好就买"
        self.db.execute("UPDATE inv_views_records SET payload=? WHERE kind='rule' AND record_id='value'",
                        (json.dumps(body),))
        left["original"]["trigger"] = body["original"]["trigger"]
        self.assertIsNone(self.fuse(left, right)["suggestion"])

    def test_untrusted_alias_cannot_replace_classification(self):
        label = self.label()
        with self.assertRaises(ValueError):
            service.views.register_rule(
                self.db, "value", 1, format_="form", original=self.ex.rule_form(), source=self.ex.SOURCE,
                classification_ref=self.pin(label) | {"category": "preference"}, path="value",
                available_at=cfg.T3, recorded_at=cfg.T3)

    def test_raw_rule_does_not_convert_unresolved_strategy_to_proposal(self):
        service.views.register_rule(self.db, "legacy", 1, format_="form",
            original=self.ex.rule_form(trigger="表现好就买"), source=self.ex.SOURCE,
            available_at=cfg.T3, recorded_at=cfg.T3)
        self.assertIsNone(self.host.fusion(cfg.T3)["suggestion"])

    def test_cannot_attach_source_from_unconfirmed_policy(self):
        label = service.views.classify_statement(
            self.db, "plain", 1, original="必须保留现金", source=self.ex.SOURCE, context="口头解释",
            scope=self.ex.SCOPE, available_at=cfg.T2, recorded_at=cfg.T2)
        with self.assertRaises(ValueError):
            self.save(label)

    def test_different_strategy_scope_cannot_be_fused(self):
        label = self.label()
        other = service.views.classify_statement(
            self.db, "other", 1, original="必须保留现金", source=self.ex.SOURCE, context="合成条件",
            scope="Nasdaq industry", available_at=cfg.T2, recorded_at=cfg.T2, policy_ref=self.host.ref)
        result = self.fuse(self.save(label), self.save(other, "short_term",
                           form=self.ex.rule_form(scope="Nasdaq industry")))
        self.assertIsNone(result["suggestion"])

    def test_withdrawal_and_external_arguments_cannot_resurrect_rule(self):
        self.both()
        self.withdraw()
        self.assertIsNone(self.host.fusion(cfg.T4)["suggestion"])

    def test_rule_refs_cannot_be_stripped_from_local_pair(self):
        _, left, right = self.both()
        raw = [dict(s) for s in self.fuse(left, right)["handoff"]["strategies"]]
        for row in raw:
            del row["rule_ref"]
        result = service.views.fusion_handoff(self.db, ["v"], mode="replay", cutoff=cfg.T3,
            policy_ref=self.host.ref, method="equal_long_short", strategies=raw)
        self.assertIsNone(result["suggestion"])

    def test_formed_pair_must_match_registered_policy_not_only_identifier(self):
        _, left, right = self.both()
        revised = self.host.f.draft(3, recorded_at=cfg.T3)
        self.host.f.decision(revised, ref="updated", at=cfg.T4)
        self.host.ref.update(version=revised["sha256"], read_at=cfg.T4,
                             available_at=cfg.T4, effective_at=cfg.T4)
        self.assertIsNone(self.fuse(left, right, at=cfg.T4)["suggestion"])

    def test_losing_policy_during_write_cannot_save_rule(self):
        label = self.label()
        self.db.execute("""CREATE TEMP TRIGGER lose_current AFTER INSERT ON inv_views_records
                        WHEN new.kind='rule' BEGIN DELETE FROM inv_policy_record
                        WHERE kind='policy'; END""")
        with self.assertRaises(ValueError):
            self.save(label)
        self.assertTrue(self.host.f.state()["configuration"])
        self.assertFalse(service.views.history(self.db, "rule", "value", cutoff=cfg.T3))

    def test_similar_intent_is_not_the_same_revision(self):
        _, left, right = self.both()
        self.label(2, cfg.T4)
        self.assertIsNone(self.fuse(left, right, at=cfg.T4)["suggestion"])

    def test_no_merge_when_strategy_scope_unspecified(self):
        _, left, right = self.both()
        result = service.views.fusion_handoff(self.db, ["v"], mode="replay", cutoff=cfg.T3,
            policy_ref=self.host.ref, rule_refs=[self.pin(left), self.pin(right)])
        self.assertEqual(result["status"], "method_unset")
        self.assertIsNone(result["suggestion"])


class ComparisonSources:
    """Synthetic decisions and three hand-priced attribution windows. No live ledger."""

    def __init__(self, host, period, ids, sample):
        from domains.quant import targets
        from test_performance_returns import benchmark

        self.host, self.period = host, period
        add, self.t = host.add, host.t
        t = self.t
        cards, refs = self.cards(ids)
        coverage = host.records["research_coverage", period["research_ref"]]
        coverage["receipts"] = refs
        self.plan = add(
            "comparison_plan", "p1", 13, period_sha256=contracts.digest(period),
            universe_sha256=contracts.digest(host.records["universe", period["universe_ref"]]),
            research_sha256=contracts.digest(coverage), portfolio_id="pf", path="value",
            account_id="acct-A", strategy_id="value", mode="actual_planning", config_id="cfg",
            position_id="opening", snapshot_sha256=contracts.digest(ids), cost_policy="net-fees",
            scope="nasdaq_common", valuation_basis="close", data_snapshot="market-13",
            decisions={},
        )
        self.release = add("comparison_publication", "p1", 19, results={})
        self.reports, self.targets, self.valuations = {}, {}, {}
        for arm, gain in (("joint", 160), ("quant", -70), ("research", 200)):
            ref = period["result_refs"][arm]
            report = self.reports[arm] = host.records["period_result", ref]
            report["available_at"] = t(19)
            run = "decision-" + arm
            legs = [
                dict(instrument_id=sid, action="set_target", price="10", weight="0.10",
                     buy_price_cap=None if arm == "quant" else "10.50", reason="selected",
                     judgment_ref=None if arm == "quant" else cards[sid],
                     score_ref=None if arm == "research" else contracts.digest([period["score_sha256"], sid]))
                for sid in sample[:2]
            ]
            expected = dict(
                decision_id=run, route=arm, currency="USD", nav="100", holdings={}, cash_weight="0.8",
                decision_at=t(13), earliest_execution_at=t(14), valid_until=t(15), legs=legs,
                constraint_ref=contracts.digest(arm), universe_sha256=self.plan["snapshot_sha256"],
                **{k: self.plan[k] for k in ("account_id", "strategy_id", "mode", "config_id",
                                             "position_id", "data_snapshot")},
            )
            packet = targets.build(expected)
            self.plan["decisions"][arm] = dict(
                expected=expected, sample=list(sample), target_sha256=packet["sha256"],
                score_sha256=None if arm == "research" else period["score_sha256"],
            )
            self.targets[arm] = add("period_target", run, 13, packet=packet)
            series = self.valuations[arm] = self.series(run, gain)
            add("period_valuation", run, 18, series=series)
            self.release["results"][arm] = dict(
                target_sha256=packet["sha256"], report_sha256=contracts.digest(report),
                series_sha256=contracts.digest(series),
            )
        self.market = benchmark(series)
        self.market.update(benchmark_ref=period["benchmark_ref"], cost_policy="net-fees")
        self.market["periods"][0].update(gross_return="0.003", cost_fraction="0.002")
        add("period_benchmark", period["benchmark_ref"], 18, benchmark=self.market)
        self.release.update(plan_sha256=contracts.digest(self.plan), benchmark_sha256=contracts.digest(self.market))

    def cards(self, ids):
        from domains.investment import policy

        db, t = self.host.db, self.t
        f = self.owner = cfg.InvestmentPolicyTests()
        f.db, f.receipts = db, {}
        f.portfolio()
        for sid in ids:
            policy.save_goal(
                db, "pf", sid, "value", 1, recorded_at=cfg.T0, lookback="12 months", valid_until=t(21),
                review_at=t(19), review_condition="revision", liquidity_needed_at=t(22),
                fund_use="reserve", budget="100", currency="USD", risk_preference="low",
                payoff_horizon="6 months", review_interval="monthly",
            )
        draft = self.draft = f.draft(goals=[(sid, "value", 1) for sid in ids])
        f.decision(draft)
        cards, refs = {}, {}
        for sid in ids:
            req, docs, _, terms = samples.example()
            jid = "j-" + sid
            for record in (req, terms):
                record.update(instrument_id=sid, policy_version=draft["sha256"], valid_until=t(20),
                              strategy_id="value", account_id="acct-A")
            req.update(judgment_id=jid, decision_at=t(11))
            req["claim"]["profit_bridge"].update(reported=sid + "-profit", one_off=sid + "-gain")
            req["hypothesis"].update(start=t(9), end=t(16), review_at=t(19))
            req["claim"]["instrument_id"] = sid
            terms.update(available_at=t(10))
            sources = {}
            for side in ("support", "against"):
                ref = req["claim"][side][0]
                source = docs[ref["id"]]
                key = sid + "-" + ref["id"]
                source.update(id=key, instrument_id=sid, available_at=t(10))
                ref.update(id=key, sha256=contracts.digest(source))
                sources[key] = source
                self.host.add("judgment_source", key, 10, value=source)
            self.host.add("judgment_terms", jid, 11, value=terms, decision_at=t(11), version=1)
            host = dict(resolve=sources.get, review_terms=lambda *args: terms)
            service.research_decision(db, "pf", req, version=1, published_at=t(12), effective_at=t(12),
                                      received_at=t(12), **host)
            refs[jid] = "in-" + sid
            receipt = service.transfer(db, "pf", jid, at=t(12), read_at=t(12), transfer_id="out-" + sid,
                                       run_id="review-1", receipt_id=refs[jid], **host)
            self.host.assertTrue(receipt["eligible"], receipt)
            cards[sid] = receipt["sha256"]
        return cards, refs

    def series(self, run, gain):
        from decimal import Decimal

        t = self.t
        scope = dict(schema_version=contracts.VERSION, run_id=run, account_id="acct-A",
                     mode="actual_planning", config_id="cfg", position_id="opening", currency="USD")
        points = [dict(as_of=t(day), nav_cents=nav, fees_cents=fees, event_upper_seq=i,
                       snapshot_digest=contracts.digest([run, day, nav]))
                  for i, (day, nav, fees) in enumerate(((13, 10000, 0), (17, 10000 + gain, 2)))]
        base = dict(start_at=t(13), end_at=t(17), start_nav_cents=10000, end_nav_cents=10000 + gain,
                    flow_cents=0, fees_cents=2, traded_cents=2000, missing=[])
        period = dict(**base, net_pnl_cents=gain, gross_pnl_cents=gain + 2,
                      net_return=str(Decimal(gain) / 10000), gross_return=str(Decimal(gain + 2) / 10000),
                      status="ok", segments=[dict(**base, recorded_pnl_cents=gain)])
        data = dict(**scope, ledger_id=contracts.digest(scope), event_upper_seq=1, strategy_ids=["value"],
                    source_ref="statement-" + run, source_version="v1", checked_at=t(18), as_of=t(17),
                    manifest_digest=contracts.digest([run, points]), fee_ref="fees-v2",
                    benchmark_ref="benchmark-v1", eligibility_ref="p1-pool", scope="nasdaq_common",
                    valuation_basis="close", cost_policy="net-fees", dividend_basis="total_return",
                    return_basis="net_total_return", cost_basis="explicit_fees_in_cash",
                    status="ok", missing=[], excluded=[], periods=[period], points=points,
                    method="time_weighted", execution_eligible=False)
        return dict(data, digest=contracts.digest(data))

    def repin_series(self, arm="joint"):
        series = self.valuations[arm]
        series["digest"] = contracts.digest({k: v for k, v in series.items() if k != "digest"})
        self.release["results"][arm]["series_sha256"] = contracts.digest(series)

    def repin_plan(self):
        self.release["plan_sha256"] = contracts.digest(self.plan)

    def repin_report(self, arm="joint"):
        self.release["results"][arm]["report_sha256"] = contracts.digest(self.reports[arm])


class ComparisonBridgeTests(unittest.TestCase):
    def setUp(self):
        self.host = h = ReviewBridgeTests()
        h.setUp()
        self.addCleanup(h.doCleanups)
        self.period = h.comparison()
        self.sources = h.sources
        self.review, self.records, self.t = h.review, h.records, h.t
        self.joint = self.sources.reports["joint"]

    def compare(self):
        return self.review.compare(self.period)

    def missing(self, key):
        r = self.compare()
        self.assertEqual(r["status"], "not_comparable")
        self.assertIn("missing_" + key, r["limitations"])
        self.assertEqual(r["coverage"]["denominator"], 4)
        self.assertFalse(any("net_return_delta" in row for row in r["differences"].values()))
        self.assertFalse(any("net_return" in row for row in r["arms"].values()))

    def test_three_independent_returns_and_paired_decisions(self):
        changes = self.host.db.total_changes
        r = self.compare()
        self.assertEqual(r["status"], "comparable_common_sample")
        self.assertEqual(r["differences"]["quant"]["net_return_delta"], "0.023")
        self.assertEqual(r["differences"]["research"]["net_return_delta"], "-0.004")
        self.assertEqual(r, self.compare())
        self.assertEqual(self.host.db.total_changes, changes)
        proof = r["evidence"]
        self.assertEqual(proof["plan_sha256"], contracts.digest(self.sources.plan))
        self.assertEqual(proof["publication_sha256"], contracts.digest(self.sources.release))
        for arm, net in (("joint", "0.016"), ("quant", "-0.007"), ("research", "0.02")):
            entry = proof["arms"][arm]
            self.assertEqual(entry["target_sha256"], self.sources.targets[arm]["packet"]["sha256"])
            self.assertEqual(entry["series_sha256"], contracts.digest(self.sources.valuations[arm]))
            self.assertEqual((entry["net_return"], entry["benchmark_return"]), (net, "0.001"))
            self.assertEqual(entry["fees_cents"], 2)
        self.assertEqual(len(proof["cards"]), 4)
        self.assertFalse(r["execution_eligible"])

    def test_modified_return_in_report(self):
        self.joint["net_return"] = "0.101"
        with self.assertRaisesRegex(ValueError, "report"):
            self.compare()

    def test_even_reissued_report_cannot_replace_valuation(self):
        self.joint["net_return"] = "0.101"
        self.sources.repin_report()
        with self.assertRaisesRegex(ValueError, "net return"):
            self.compare()

    def test_selected_inside_coverage_must_match_target(self):
        self.joint["selected"] = ["D"]
        self.sources.repin_report()
        with self.assertRaisesRegex(ValueError, "selection"):
            self.compare()

    def test_identity_of_research_roster_cannot_change(self):
        self.records["research_coverage", "p1-cards"]["members"].reverse()
        with self.assertRaisesRegex(ValueError, "roster"):
            self.compare()

    def test_unpublished_results_do_not_have_a_delta(self):
        del self.records["comparison_publication", "p1"]
        self.missing("comparison_publication")

    def test_plan_received_after_decision_is_not_evidence(self):
        self.sources.plan["received_at"] = self.t(14)
        self.missing("comparison_plan")

    def test_cannot_use_self_report_without_ledger(self):
        self.review.research_db = None
        self.missing("judgment_register")

    def test_target_absent(self):
        del self.records["period_target", "decision-research"]
        self.missing("period_target")

    def test_missing_market_return(self):
        del self.records["period_benchmark", "benchmark-v1"]
        self.missing("period_benchmark")

    def test_missing_valuation(self):
        del self.records["period_valuation", "decision-quant"]
        self.missing("period_valuation")

    def test_swapped_targets(self):
        self.sources.targets["joint"]["packet"] = self.sources.targets["research"]["packet"]
        with self.assertRaisesRegex(ValueError, "TARGET_MISMATCH"):
            self.compare()

    def test_packet_rehash_does_not_change_decision(self):
        from domains.quant import targets
        packet = self.sources.targets["joint"]["packet"]
        packet["request"]["legs"][0]["price"] = "9.99"
        self.sources.targets["joint"]["packet"] = targets.build(packet["request"])
        with self.assertRaisesRegex(ValueError, "TARGET_MISMATCH"):
            self.compare()

    def test_replaced_paired_receipt(self):
        roster = self.records["research_coverage", "p1-cards"]
        roster["receipts"]["j-A"] = "in-B"
        self.sources.plan["research_sha256"] = contracts.digest(roster)
        self.sources.repin_plan()
        with self.assertRaisesRegex(ValueError, "UNPAIRED_RESEARCH"):
            self.compare()

    def test_missing_judgment_fact(self):
        del self.records["judgment_source", "A-profit"]
        self.missing("judgment_source")

    def test_revised_terms_do_not_support_old_card(self):
        self.records["judgment_terms", "j-A"]["value"]["quote"] = "9.99"
        with self.assertRaisesRegex(ValueError, "RECHECK_RESEARCH"):
            self.compare()

    def test_withdrawal_visible_pre_decision(self):
        now = self.t(13)
        judgment.withdraw(self.host.db, "j-A", previous_version=1, reason="evidence withdrawn",
                          published_at=now, received_at=now, effective_at=now)
        with self.assertRaisesRegex(ValueError, "RECHECK_RESEARCH"):
            self.compare()

    def test_account_mixing_cannot_be_republished(self):
        s = self.sources.valuations["joint"]
        s["account_id"] = "different"
        self.sources.repin_series()
        with self.assertRaisesRegex(ValueError, "scope"):
            self.compare()

    def test_no_portfolio_substitution(self):
        self.sources.release["results"]["joint"]["target_sha256"] = self.sources.targets["quant"]["packet"]["sha256"]
        with self.assertRaisesRegex(ValueError, "target"):
            self.compare()

    def test_fee_schedule_mismatch(self):
        self.sources.valuations["quant"]["fee_ref"] = "cost-old"
        self.sources.repin_series("quant")
        with self.assertRaisesRegex(ValueError, "scope"):
            self.compare()

    def test_rehashed_series_net_amount_is_recomputed(self):
        s = self.sources.valuations["joint"]
        s["periods"][0]["net_return"] = "0.015"
        self.sources.repin_series()
        with self.assertRaisesRegex(ValueError, "PERIOD_RECONCILIATION"):
            self.compare()

    def test_no_unpermitted_market_comparison(self):
        self.sources.market["permitted"] = False
        self.sources.release["benchmark_sha256"] = contracts.digest(self.sources.market)
        with self.assertRaisesRegex(ValueError, "benchmark"):
            self.compare()

    def test_consistent_invented_benchmark_in_all_reports(self):
        for arm, report in self.sources.reports.items():
            report["benchmark_return"] = "0.002"
            self.sources.repin_report(arm)
        with self.assertRaisesRegex(ValueError, "benchmark"):
            self.compare()

    def test_later_results_cannot_backdate_the_publication(self):
        self.sources.release["available_at"] = self.t(17)
        with self.assertRaisesRegex(ValueError, "publication"):
            self.compare()

    def test_refresh_checks_access_on_return(self):
        original = self.review.resolve
        observed = []

        def lose(kind, key, **clocks):
            if kind == "period_valuation" and key == "decision-joint":
                observed.append(key)
                if len(observed) > 1:
                    return None
            return original(kind, key, **clocks)

        self.review.resolve = lose
        with self.assertRaisesRegex(PermissionError, "changed during use"):
            self.compare()
        self.assertEqual(len(observed), 2)

    def test_withdrawal_after_period_does_not_change_earlier_review(self):
        self.sources.owner.decision(self.sources.draft, action="withdraw", at=self.t(18), ref="retract")
        r = self.compare()
        self.assertEqual(r["evidence"]["cards"]["A"],
                         self.sources.targets["research"]["packet"]["request"]["legs"][0]["judgment_ref"])

    def retarget(self, arm="joint"):
        from domains.quant import targets

        row = self.sources.plan["decisions"][arm]
        packet = targets.build(row["expected"])
        self.sources.targets[arm]["packet"] = packet
        row["target_sha256"] = packet["sha256"]
        self.sources.release["results"][arm]["target_sha256"] = packet["sha256"]
        self.sources.repin_plan()

    def test_decision_cannot_use_another_opening_wealth(self):
        self.sources.plan["decisions"]["joint"]["expected"]["nav"] = "200.00"
        self.retarget()
        with self.assertRaisesRegex(ValueError, "opening"):
            self.compare()

    def test_no_extra_holdings_in_one_arm(self):
        expected = self.sources.plan["decisions"]["quant"]["expected"]
        expected["holdings"] = {"A": 1}
        self.retarget("quant")
        with self.assertRaisesRegex(ValueError, "opening"):
            self.compare()

    def test_reissued_card_digest_for_another_instrument(self):
        request = self.sources.plan["decisions"]["joint"]["expected"]
        request["legs"][0]["judgment_ref"] = request["legs"][1]["judgment_ref"]
        self.retarget()
        with self.assertRaisesRegex(ValueError, "judgment"):
            self.compare()

    def test_republished_price_ceiling_cannot_loosen_card(self):
        self.sources.plan["decisions"]["joint"]["expected"]["legs"][0]["buy_price_cap"] = "11.00"
        self.retarget()
        with self.assertRaisesRegex(ValueError, "judgment"):
            self.compare()

    def test_one_arm_cannot_use_another_position(self):
        self.sources.plan["decisions"]["joint"]["expected"]["position_id"] = "old"
        self.retarget()
        with self.assertRaisesRegex(ValueError, "target"):
            self.compare()

    def test_one_arm_cannot_claim_a_different_score_version(self):
        self.sources.plan["decisions"]["quant"]["score_sha256"] = "another"
        self.sources.repin_plan()
        with self.assertRaisesRegex(ValueError, "target"):
            self.compare()

    def test_coverage_drift_even_if_new_gap_was_already_unscored(self):
        h = ReviewBridgeTests()
        h.setUp()
        self.addCleanup(h.doCleanups)
        p = h.comparison(hundred=True)
        h.records["research_coverage", p["research_ref"]]["members"].pop()
        self.assertEqual(len(h.records["universe", p["universe_ref"]]["eligible"]), 100)
        with self.assertRaisesRegex(ValueError, "decision roster revised"):
            h.review.compare(p)

    def test_publication_cannot_precede_market_information(self):
        self.sources.market.update(available_at=self.t(20))
        self.sources.release["benchmark_sha256"] = contracts.digest(self.sources.market)
        with self.assertRaisesRegex(ValueError, "benchmark"):
            self.compare()

    def test_membership_cannot_be_reissued_without_cards(self):
        roster = self.records["research_coverage", "p1-cards"]
        del roster["receipts"]["j-D"]
        self.sources.plan["research_sha256"] = contracts.digest(roster)
        self.sources.repin_plan()
        with self.assertRaisesRegex(ValueError, "judgment roster"):
            self.compare()

    def test_withdrawal_during_final_source_reread_rolls_back(self):
        original = self.review.resolve
        seen = []

        def revoke(kind, ref, **clocks):
            if kind == "comparison_publication":
                seen.append(ref)
                if len(seen) == 2:
                    t = self.t(13)
                    judgment.withdraw(self.host.db, "j-A", previous_version=1, reason="correction",
                                      published_at=t, received_at=t, effective_at=t)
            return original(kind, ref, **clocks)

        self.review.resolve = revoke
        with self.assertRaisesRegex(PermissionError, "register changed"):
            self.compare()
        self.assertTrue(self.host.db.in_transaction)
        self.review.resolve = original
        self.assertEqual(self.compare()["status"], "comparable_common_sample")

    def test_percent_is_compared_to_converted_fraction(self):
        from decimal import Decimal

        self.period["return_unit"] = "percent"
        for arm, report in self.sources.reports.items():
            report.update(return_unit="percent", net_return=str(100 * Decimal(report["net_return"])),
                          benchmark_return="0.1")
            self.sources.repin_report(arm)
        self.sources.plan["period_sha256"] = contracts.digest(self.period)
        self.sources.repin_plan()
        r = self.compare()
        self.assertEqual(Decimal(r["differences"]["quant"]["net_return_delta"]), Decimal("2.3"))
        self.assertEqual(r["evidence"]["arms"]["joint"]["return_unit"], "fraction")

    def test_invalid_sample_retains_coverage_but_no_unverified_amounts(self):
        self.joint["sample"] = ["A", "B"]
        r = self.compare()
        self.assertEqual(r["status"], "not_comparable")
        self.assertIn("not_common_sample", r["arms"]["joint"]["gaps"])
        self.assertEqual(r["coverage"]["denominator"], 4)
        self.assertNotIn("net_return", r["arms"]["joint"])
        self.assertIsNone(r["evidence"])

    def test_result_must_belong_to_same_decision_date(self):
        self.sources.plan["decisions"]["joint"]["expected"]["decision_at"] = self.t(12)
        self.retarget()
        with self.assertRaisesRegex(ValueError, "target"):
            self.compare()

    def test_incomplete_period_evidence_keeps_recorded_failure(self):
        self.joint["failure"] = "stale prices"
        r = self.compare()
        self.assertIn("stale prices", r["arms"]["joint"]["gaps"])
        self.assertIsNone(r["evidence"])
        self.assertEqual(r["status"], "not_comparable")

    def test_review_must_reject_truncated_publication(self):
        del self.sources.release["results"]["joint"]["series_sha256"]
        with self.assertRaisesRegex(ValueError, "incomplete"):
            self.compare()
