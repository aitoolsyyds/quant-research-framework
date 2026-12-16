import copy
from hashlib import sha256
import sqlite3
import unittest

from domains.investment import context


START = "2025-01-06T09:00:00-05:00"
OPEN = "2025-01-06T10:00:00-05:00"
MID = "2025-01-06T12:00:00-05:00"
CLOSE = "2025-01-06T16:00:00-05:00"
LATE = "2025-01-06T18:00:00-05:00"
NEXT = "2025-01-07T10:00:00-05:00"
AFTER = "2025-01-07T12:00:00-05:00"
PERIOD = ("2024-10-01", "2024-12-31")
SECURITY = "TEST:PERMANENT:100"
BENCHMARK = "TEST:INDEX:200"


def sample_hash(key):
    return sha256(key.encode()).hexdigest()


def evidence(key, kind, data, *, rev="v1", parent=None, document=None,
             published=OPEN, available=OPEN, received=OPEN, read=OPEN):
    return {
        "id": key, "document_id": document or f"fixture:{key}", "revision_id": rev,
        "previous_revision_id": parent, "source": f"fixture://original/{key}/{rev}",
        "locator": "page 2, table 1, row 3", "excerpt": f"Frozen excerpt for {key}",
        "source_kind": kind, "sha256": sample_hash(f"{key}:{rev}"),
        "published_at": published, "available_at": available,
        "received_at": received, "read_at": read, "data": data,
    }


def resolver(*records):
    def lookup(key):
        return [record for record in records if record["id"] == key]
    return lookup


def pins(*records):
    return [(record["id"], record["revision_id"]) for record in records]


def path(target, support, against=(), *, effect="pressure", **scope):
    return {"target": target, "mechanism": ["Orders repriced", "Margins could change"],
            "effect": effect, "support": list(support), "against": list(against),
            "falsifier": "No repricing in the next disclosure", **scope}


def indicator(**kw):
    return evidence("indicator", "official_indicator",
                    {"topic": "Policy rate", "value": "4.25", "unit": "percent",
                     "period": PERIOD, "direction": "up"}, **kw)


def scope(**kw):
    return {"region": "US", "period": PERIOD, "basis": "wholesale",
            "product": "copper", **kw}


def industry_finding(key, metric, **kw):
    data = {**scope(), "metric": metric, "value": "35.0500", "unit": "tonnes", **kw}
    return evidence(key, "release", data)


def company_finding(key, topic, *, kind="filing", finding="Disclosed terms", **kw):
    return evidence(key, kind, {"topic": topic, "claim_key": topic,
                               "instrument_id": SECURITY, "period": PERIOD,
                               "basis": "as reported", "finding": finding, **kw})


def event(key, *, occurred=OPEN, precision="minute", instrument_id=SECURITY, **kw):
    return evidence(key, "filing",
                    {"instrument_id": instrument_id, "occurred_at": occurred, "precision": precision},
                    **kw)


def observation(measure, instrument_id=SECURITY, at=MID):
    return evidence(measure, "market_observation",
                    {"instrument_id": instrument_id, "measure": measure, "observed_at": at,
                     "value": "228.3400", "currency": "USD", "unit": "per_share"},
                    published=at, available=at, received=at, read=at)


def point(at, value, *, read=None, currency="USD"):
    return {"observed_at": at, "value": value, "unit": "per_share", "currency": currency,
            "available_at": at, "received_at": at, "read_at": at if read is None else read,
            "source": "fixture://exchange", "locator": "table A",
            "revision_id": "v1", "sha256": sample_hash(at)}


def market_packet():
    return {"id": "transfer-1", "version": "fixture-release-v1", "sha256": sample_hash("transfer-1"),
            "series": {SECURITY: {"frequency": "intraday", "observations": [
                point(OPEN, "30.4000"), point(MID, "31.01")]},
                       BENCHMARK: {"frequency": "intraday", "observations": [
                point(OPEN, "220.1000"), point(MID, "221.50")]}}}


class InvestmentContextTests(unittest.TestCase):
    def setUp(self):
        self.db = sqlite3.connect(":memory:")
        self.addCleanup(self.db.close)
        context.install(self.db)

    def event_card(self, key, *records, **kwargs):
        options = {
            "resolve": resolver(*records), "instrument_id": SECURITY, "as_of": CLOSE,
            "windows": {"price": (START, CLOSE), "volume": (START, CLOSE),
                        "expectations": (START, LATE)},
            "benchmark_id": BENCHMARK, **kwargs,
        }
        return context.event_context(self.db, key, "earnings", **options)

    def market_card(self, key, packet, **kwargs):
        options = {
            "scope_id": "policy:nasdaq:related-assets:1", "asset_ids": (SECURITY, BENCHMARK),
            "window": (START, CLOSE), "as_of": CLOSE, "min_samples": 2,
            "resolve_market": lambda ref, at: packet if ref == "transfer-1" else None,
            "resolve_scope": lambda ref, at: (SECURITY, BENCHMARK), **kwargs,
        }
        return context.market_context(self.db, key, "transfer-1", **options)

    def test_S02_05_ok(self):
        rate = indicator()
        policy = evidence("policy", "official_policy", {"topic": "Guidance", "finding": "Maintain stance"})
        result = context.macro_context(
            "Will financing costs change?", pins(rate, policy), as_of=MID,
            resolve=resolver(rate, policy),
            paths=[path("Industry and company", ["indicator"], ["policy"],
                        confounders=["Refinancing deadlines"])],
            impact_scope=["US publishers", SECURITY], unknowns=["Debt repricing dates"],
        )
        self.assertEqual([row["topic"] for row in result["facts"]], ["Policy rate", "Guidance"])
        self.assertEqual(result["facts"][0]["direction"], "up")
        self.assertEqual(result["facts"][0]["value"], "4.25")
        self.assertEqual(result["transmission"][0]["mechanism"], ["Orders repriced", "Margins could change"])
        self.assertEqual(result["transmission"][0]["against"][0]["locator"], policy["locator"])
        self.assertEqual(result["transmission"][0]["confounders"], ["Refinancing deadlines"])
        self.assertEqual(result["impact_scope"], ["US publishers", SECURITY])
        self.assertEqual(result["unknowns"], ["Debt repricing dates"])

    def test_S02_05_error(self):
        initial = indicator()
        revised = indicator(rev="v2", parent="v1", published=MID, available=MID, received=LATE, read=LATE)
        future = evidence("future", "official_policy", {"topic": "Guidance", "finding": "Future"},
                          published=NEXT, available=NEXT, received=NEXT, read=NEXT)
        result = context.macro_context(
            "Change?", pins(initial, revised, future), as_of=CLOSE, mode="research",
            resolve=resolver(initial, revised, future), paths=[path("Issuers", ["future"])],
        )
        self.assertEqual([row["evidence"]["revision_id"] for row in result["facts"]], ["v2"])
        self.assertIn({"reason": "not_current_at_cutoff", "ref": "indicator"}, result["gaps"])
        self.assertIn({"reason": "unavailable_at_cutoff", "ref": "future"}, result["gaps"])
        self.assertEqual(result["transmission"][0]["status"], "insufficient_evidence")
        self.assertEqual(result["causal_conclusion"], "unestablished")
        self.assertEqual(result["status"], "limited")

    def test_S02_05_acceptance(self):
        rate = indicator()
        result = context.macro_context("Rates rise", pins(rate), as_of=MID, resolve=resolver(rate))
        self.assertEqual(result["facts"][0]["direction"], "up")
        self.assertEqual(result["transmission"], [])
        self.assertIn("transmission_unestablished", result["unknowns"])
        self.assertFalse({"buy", "orders", "trade_signal", "decision"} & result.keys())

    def test_replay_and_historical_visibility_diverge_at_exact_read_boundary(self):
        first = indicator()
        second = indicator(rev="v2", parent="v1", published=MID, available=MID, received=MID, read=CLOSE)
        records = resolver(first, second)
        historical = context.macro_context("Q", pins(second), as_of=MID, mode="research", resolve=records)
        replay = context.macro_context("Q", pins(first, second), as_of=MID, resolve=records)
        boundary = context.macro_context("Q", pins(second), as_of="2025-01-06T21:00:00+00:00", resolve=records)
        self.assertEqual(historical["facts"][0]["evidence"]["revision_id"], "v2")
        self.assertGreater(historical["facts"][0]["evidence"]["read_at"], historical["as_of"])
        self.assertEqual(replay["facts"][0]["evidence"]["revision_id"], "v1")
        self.assertEqual(boundary["facts"][0]["evidence"]["revision_id"], "v2")

    def test_revision_forks_and_mixed_document_versions_are_withheld(self):
        one = indicator(document="bulletin")
        two = indicator(document="bulletin", rev="v2", parent="v1")
        other = evidence("other", "official_policy", {"topic": "Policy", "finding": "Hold"}, document="bulletin")
        mixed = context.macro_context("Q", pins(two, other), as_of=CLOSE, resolve=resolver(one, two, other))
        self.assertEqual(mixed["facts"], [])
        self.assertIn({"reason": "mixed_document_revisions", "ref": "bulletin"}, mixed["gaps"])
        fork = indicator(document="bulletin", rev="v3", parent="v1")
        disputed = context.macro_context("Q", pins(two), as_of=CLOSE, resolve=resolver(one, two, fork))
        self.assertEqual(disputed["facts"], [])
        self.assertIn({"reason": "revision_conflict", "ref": "indicator"}, disputed["gaps"])

    def test_evidence_rejects_bad_time_or_bare_numeric_amount(self):
        for row in (indicator(available="2025-01-06T10:00:00"),
                    indicator(received=MID, read=OPEN)):
            with self.subTest(row=row), self.assertRaises(ValueError):
                context.macro_context("Q", pins(row), as_of=CLOSE, resolve=resolver(row))
        row = indicator()
        row["data"]["value"] = 4.25
        with self.assertRaises(ValueError):
            context.macro_context("Q", pins(row), as_of=CLOSE, resolve=resolver(row))

    def test_reference_only_evidence_keeps_locator_and_surfaces_limitation(self):
        row = indicator()
        del row["excerpt"]
        result = context.macro_context("Q", pins(row), as_of=CLOSE, resolve=resolver(row))
        self.assertIsNone(result["facts"][0]["evidence"]["excerpt"])
        self.assertEqual(result["facts"][0]["evidence"]["locator"], row["locator"])
        self.assertIn({"reason": "reference_only", "ref": "indicator"}, result["gaps"])

    def test_S02_06_ok(self):
        findings = [industry_finding(metric, metric) for metric in ("demand", "supply", "inventory", "price", "cost")]
        result = context.industry_context(
            "Materials", pins(*findings), as_of=MID, valid_until=CLOSE, resolve=resolver(*findings),
            paths=[path("Refiner", ["price", "demand"], ["supply"], effect="benefit",
                        role="producer", **scope()),
                   path("Cable maker", ["cost"], ["inventory"], role="buyer", **scope())],
        )
        self.assertEqual(result["industry"], "Materials")
        self.assertEqual(result["valid_until"], "2025-01-06T21:00:00.000000+00:00")
        self.assertEqual(result["slices"][0]["missing_metrics"], [])
        self.assertEqual([row["effect"] for row in result["exposures"]], ["benefit", "pressure"])
        self.assertEqual(result["exposures"][0]["against"][0]["id"], "supply")

    def test_S02_06_error(self):
        domestic = industry_finding("a", "price")
        overseas = industry_finding("b", "price", region="EU")
        prior = industry_finding("c", "price", period=("2024-07-01", "2024-09-30"))
        result = context.industry_context(
            "Materials", pins(domestic, overseas, prior), as_of=MID, valid_until=CLOSE,
            resolve=resolver(domestic, overseas, prior),
            paths=[path("Refiner", ["a", "b", "c"], role="producer", **scope())],
        )
        self.assertEqual(len(result["slices"]), 3)
        self.assertIn({"reason": "incomparable_slices", "ref": "Materials"}, result["gaps"])
        self.assertEqual(result["exposures"][0]["status"], "insufficient_evidence")
        self.assertEqual(result["exposures"][0]["effect"], "unknown")
        self.assertEqual([ref["id"] for ref in result["exposures"][0]["support"]], ["a"])

    def test_S02_06_acceptance(self):
        price = industry_finding("raw copper", "price", direction="up", price_role="input",
                                 currency="USD", unit="price")
        result = context.industry_context(
            "Copper", pins(price), as_of=MID, valid_until=CLOSE, resolve=resolver(price),
            paths=[path("Mine", ["raw copper"], effect="benefit", role="producer", **scope()),
                   path("Buyer", ["raw copper"], effect="pressure", role="buyer", **scope()),
                   path("Uniform buyer benefit", ["raw copper"], effect="benefit", role="buyer", **scope())],
        )
        self.assertEqual([(x["role"], x["effect"]) for x in result["exposures"]],
                         [("producer", "benefit"), ("buyer", "pressure"), ("buyer", "unknown")])
        self.assertEqual(result["exposures"][2]["status"], "insufficient_evidence")

    def test_industry_keeps_unit_conflicts_and_rejects_expired_card(self):
        one = industry_finding("a", "price", unit="price", currency="USD")
        two = industry_finding("b", "price", unit="price", currency="EUR")
        records = resolver(one, two)
        result = context.industry_context(
            "Copper", pins(one, two), resolve=records, as_of=MID, valid_until=CLOSE,
            paths=[path("Mine", ["a"], role="producer", **scope())],
        )
        self.assertEqual(result["exposures"][0]["support"], [])
        self.assertEqual(result["exposures"][0]["status"], "insufficient_evidence")
        self.assertEqual([fact["currency"] for fact in result["slices"][0]["facts"]], ["USD", "EUR"])
        with self.assertRaisesRegex(ValueError, "validity"):
            context.industry_context("Copper", [], resolve=records, as_of=MID, valid_until=MID)

    def test_S02_07_ok(self):
        records = [company_finding(topic, topic) for topic in
                   ("segments", "customers", "competition", "capital_allocation", "management", "governance")]
        result = context.company_context(SECURITY, pins(*records), as_of=MID, resolve=resolver(*records))
        self.assertEqual(result["instrument_id"], SECURITY)
        self.assertEqual(len(result["key_claims"]), 6)
        self.assertEqual(result["missing_disclosures"], [])
        self.assertEqual(result["status"], "descriptive")
        self.assertEqual(result["key_claims"][0]["evidence"]["source"], records[0]["source"])

    def test_S02_07_error(self):
        disclosure = company_finding("official", "customers", finding="Two concentrated customers")
        publicity = company_finding("press", "customers", kind="publicity", finding="No concentration")
        result = context.company_context(SECURITY, pins(disclosure, publicity), as_of=MID,
                                         resolve=resolver(disclosure, publicity))
        self.assertEqual(result["status"], "conflict")
        conflict, = result["conflicts"]
        self.assertEqual(conflict["disclosure"]["finding"], "Two concentrated customers")
        self.assertEqual(conflict["publicity"]["finding"], "No concentration")
        self.assertIn("governance", result["missing_disclosures"])

    def test_S02_07_acceptance(self):
        disclosure = company_finding("official", "segments", finding="Subscription revenue disclosed")
        contrary = company_finding("demand", "customers", finding="One large contract expires")
        result = context.company_context(
            SECURITY, pins(disclosure, contrary), as_of=MID, resolve=resolver(disclosure, contrary),
            hypotheses=[{"statement": "Recurring revenue could grow", "support": ["official"],
                         "against": ["demand"], "falsifier": "Next renewal is not signed"}],
        )
        self.assertTrue(all(row["evidence"]["locator"] for row in result["key_claims"]))
        hypothesis, = result["hypotheses"]
        self.assertEqual(hypothesis["status"], "hypothesis")
        self.assertEqual(hypothesis["against"][0]["sha256"], contrary["sha256"])
        self.assertNotIn(hypothesis["statement"], [row["finding"] for row in result["key_claims"]])

    def test_company_different_securities_and_uncomparable_disclosures(self):
        filing = company_finding("file", "customers", value="20.0", unit="percent")
        press = company_finding("press", "customers", kind="publicity", value="20.00", unit="percent")
        other = company_finding("other", "management", instrument_id=BENCHMARK)
        result = context.company_context(SECURITY, pins(filing, press, other), as_of=MID,
                                         resolve=resolver(filing, press, other))
        self.assertEqual(result["conflicts"], [])
        self.assertIn("management", result["missing_disclosures"])
        self.assertIn({"reason": "other_instrument", "ref": "other"}, result["gaps"])

    def test_S02_11_ok(self):
        primary = event("earnings")
        measures = [observation("price"), observation("volume"), observation("expectations"),
                    observation("benchmark", BENCHMARK)]
        result = self.event_card("event-1", primary, *measures, observations=pins(*measures),
                                 paths=[path(SECURITY, ["earnings"], ["benchmark"])])
        self.assertEqual(result["events"][0]["evidence"]["locator"], primary["locator"])
        self.assertEqual(result["benchmark_id"], BENCHMARK)
        self.assertEqual(result["observe_until"], "2025-01-06T23:00:00.000000+00:00")
        self.assertEqual(set(result["windows"]), {"price", "volume", "expectations"})
        self.assertEqual(result["transmission"][0]["status"], "hypothesis")
        self.assertEqual(result["observations"]["price"][0]["value"], "228.3400")
        self.assertIn("observation_window_open", result["limitations"])

    def test_S02_11_error(self):
        primary = event("earnings", occurred="2025-01-06", precision="day")
        same_day = event("contract", occurred=MID, published=MID, available=MID, received=MID, read=MID)
        unrelated = event("unrelated", instrument_id=BENCHMARK)
        result = self.event_card("event-1", primary, same_day, unrelated, related=["contract", "unrelated"])
        self.assertEqual([row["id"] for row in result["events"]], ["earnings", "contract"])
        self.assertIn("imprecise_event_time", result["limitations"])
        self.assertIn("contemporaneous_events", result["limitations"])
        self.assertEqual(result["status"], "descriptive")
        self.assertEqual(result["causal_conclusion"], "unestablished")

    def test_S02_11_acceptance(self):
        primary = event("earnings")
        same_day = event("contract", occurred=MID, published=MID, available=MID, received=MID, read=MID)
        revision = event("earnings", rev="v2", parent="v1", published=NEXT,
                         available=NEXT, received=NEXT, read=NEXT)
        market = observation("price")
        original = self.event_card("event-old", primary, same_day, revision, market, related=["contract"],
                                   observations=pins(market))
        new = self.event_card("event-new", primary, same_day, revision, market, related=["contract"],
                              as_of=AFTER, observations=pins(market))
        self.assertEqual(len(original["events"]), 2)
        self.assertIn("contemporaneous_events", original["limitations"])
        self.assertEqual(original["revisions"], [])
        self.assertEqual(new["revisions"][0]["evidence"]["revision_id"], "v2")
        self.assertEqual(new["revisions"][0]["publication_in_windows"], [])
        self.assertEqual(new["revisions"][0]["availability_in_windows"], [])
        self.assertEqual(new["events"], original["events"])
        self.assertEqual(new["observations"], original["observations"])
        self.assertEqual(context.read_snapshot(self.db, "event", "event-old"), original)

    def test_announced_future_day_is_not_an_occurred_event(self):
        primary = event("earnings", occurred="2025-01-08", precision="day")
        result = self.event_card("future-earnings", primary)

        self.assertEqual(result["status"], "missing_data")
        self.assertEqual(result["events"], [])
        self.assertIn({"reason": "event_after_cutoff", "ref": "earnings"}, result["gaps"])
        self.assertEqual(
            [(row["id"], row["occurred_at"]) for row in result["announcements"]],
            [("earnings", "2025-01-08")],
        )

    def test_day_precision_crosses_cutoff_at_source_midnight(self):
        primary = event("earnings", occurred="2025-01-07", precision="day")
        before = self.event_card("before-midnight", primary, as_of="2025-01-07T04:59:59+00:00")
        at = self.event_card("at-midnight", primary, as_of="2025-01-07T05:00:00+00:00")

        self.assertEqual(before["events"], [])
        self.assertEqual(before["announcements"][0]["id"], "earnings")
        self.assertEqual(at["events"][0]["occurred_at"], "2025-01-07")
        self.assertEqual(at["status"], "descriptive")
        self.assertIn("imprecise_event_time", at["limitations"])

    def test_day_precision_uses_named_source_timezone_when_offset_changes(self):
        primary = event("earnings", occurred="2025-07-08", precision="day")
        primary["data"]["source_timezone"] = "America/New_York"
        result = self.event_card("after-summer-midnight", primary, as_of="2025-07-08T04:30:00+00:00")

        self.assertEqual(result["events"][0]["occurred_at"], "2025-07-08")
        self.assertEqual(result["status"], "descriptive")

    def test_future_revisions_and_related_events_are_announcements(self):
        primary = event("earnings")
        day_revision = event("earnings", rev="v2", parent="v1", occurred="2025-01-08", precision="day")
        timed_revision = event("earnings", rev="v3", parent="v2", occurred=NEXT)
        related = event("contract", occurred="2025-01-08", precision="day")
        records = (primary, day_revision, timed_revision, related)

        before = self.event_card("before-future-revisions", *records, related=["contract"])
        self.assertEqual([row["id"] for row in before["events"]], ["earnings"])
        self.assertEqual(before["revisions"], [])
        self.assertEqual(pins(*(row["evidence"] for row in before["announcements"])),
                         [("earnings", "v2"), ("earnings", "v3"), ("contract", "v1")])
        self.assertNotIn("contemporaneous_events", before["limitations"])

        after = self.event_card("after-future-revisions", *records, as_of=AFTER)
        self.assertEqual(after["events"], before["events"])
        self.assertEqual(after["revisions"][0]["evidence"]["revision_id"], "v3")
        self.assertEqual(after["announcements"][0]["evidence"]["revision_id"], "v2")
        self.assertEqual(context.read_snapshot(self.db, "event", "before-future-revisions"), before)

    def test_event_windows_check_market_observation_time_and_exact_endpoint(self):
        primary = event("earnings")
        exact = observation("price", at=CLOSE)
        late = observation("volume", at=LATE)
        wrong_benchmark = observation("benchmark", SECURITY)
        result = self.event_card("event-1", primary, exact, late, wrong_benchmark, as_of=LATE,
                                 observations=pins(exact, late, wrong_benchmark))
        self.assertEqual(len(result["observations"]["price"]), 1)
        self.assertEqual(result["observations"]["volume"], [])
        self.assertEqual(result["observations"]["benchmark"], [])
        self.assertIn({"reason": "inapplicable_observation", "ref": "benchmark"}, result["gaps"])

    def test_event_noncontemporaneous_source_is_not_an_automatic_confounder(self):
        primary = event("earnings")
        unrelated = event("later", occurred=NEXT, published=NEXT, available=NEXT, received=NEXT, read=NEXT)
        result = self.event_card("event-1", primary, unrelated, related=["later"], as_of=AFTER)
        self.assertEqual([row["id"] for row in result["events"]], ["earnings"])
        self.assertNotIn("contemporaneous_events", result["limitations"])
        self.assertIn({"reason": "unbound_contemporaneous_event", "ref": "later"}, result["gaps"])

    def test_S02_12_ok(self):
        packet = market_packet()
        paired = self.market_card("market-1", packet)
        self.assertEqual(paired["environment"]["asset_ids"], [SECURITY, BENCHMARK])
        self.assertEqual(paired["comparison"]["aligned_at"],
                         ["2025-01-06T15:00:00.000000+00:00", "2025-01-06T17:00:00.000000+00:00"])
        self.assertEqual(paired["comparison"]["sample_count"], 2)
        self.assertEqual(paired["uncertainty"], ["relationship_unestablished"])
        packet["analysis"] = {"basis_sha256": paired["basis_sha256"], "method": "fixture-reviewed-note",
                              "environment": "Brief recovery", "relationship": "Both series rose in the window",
                              "locator": "review appendix 2", "available_at": CLOSE,
                              "received_at": CLOSE, "read_at": CLOSE}
        reviewed = self.market_card("market-2", packet)
        self.assertEqual(reviewed["environment"]["description"], "Brief recovery")
        self.assertEqual(reviewed["comparison"]["analysis"]["locator"], "review appendix 2")
        self.assertEqual(reviewed["source_packet"]["version"], "fixture-release-v1")

    def test_S02_12_error(self):
        packet = market_packet()
        packet["series"][BENCHMARK] = {"frequency": "daily", "observations": [point(MID, "200.00")]}
        packet["authorized"] = True
        result = self.market_card("market-limited", packet,
                                  asset_ids=(SECURITY, BENCHMARK, "TEST:SCOPE:OTHER"))
        self.assertFalse(result["comparison"]["usable"])
        self.assertEqual(result["comparison"]["aligned_at"], [])
        self.assertEqual(result["denied_assets"], ["TEST:SCOPE:OTHER"])
        self.assertCountEqual(result["uncertainty"],
                              ["scope_not_authorized", "frequency_mismatch", "timestamp_mismatch",
                               "insufficient_samples", "relationship_unestablished"])
        self.assertEqual(result["status"], "limited")

    def test_S02_12_acceptance(self):
        original_input = market_packet()
        original = self.market_card("market-old", original_input)
        later = copy.deepcopy(original_input)
        later["series"][SECURITY]["observations"].extend([point(CLOSE, "32.55"), point(NEXT, "99.99")])
        with self.assertRaisesRegex(ValueError, "identity conflict"):
            self.market_card("market-old", later)
        self.assertEqual(context.read_snapshot(self.db, "market", "market-old"), original)
        self.assertEqual(self.market_card("market-old", original_input), original)
        new = self.market_card("market-new", later)
        self.assertEqual(len(new["inputs"][SECURITY]["observations"]), 3)
        self.assertEqual(len(original["inputs"][SECURITY]["observations"]), 2)
        self.assertNotIn("99.99", [item["value"] for item in new["inputs"][SECURITY]["observations"]])

    def test_market_never_resolves_packet_without_trusted_scope(self):
        def unexpected_lookup(*args):
            self.fail("market packet lookup occurred without authorized scope")

        result = self.market_card("limited", market_packet(), resolve_market=unexpected_lookup,
                                  resolve_scope=lambda ref, at: None)
        self.assertEqual(result["denied_assets"], [SECURITY, BENCHMARK])
        self.assertEqual(result["inputs"], {})
        self.assertIsNone(result["source_packet"])

    def test_market_holdout_read_time_and_review_digest(self):
        packet = market_packet()
        packet["series"][BENCHMARK]["observations"][-1] = point(MID, "221.50", read=LATE)
        packet["analysis"] = {"basis_sha256": sample_hash("other inputs"), "method": "bound elsewhere"}
        historical = self.market_card("research", packet, mode="research")
        replay = self.market_card("replay", packet)
        self.assertEqual(historical["comparison"]["sample_count"], 2)
        self.assertEqual(replay["comparison"]["sample_count"], 1)
        self.assertIn("analysis_basis_mismatch", historical["uncertainty"])
        self.assertIsNone(historical["comparison"]["analysis"])
        self.assertIn("insufficient_samples", replay["uncertainty"])

    def test_market_review_read_after_cutoff_cannot_change_replay(self):
        packet = market_packet()
        baseline = self.market_card("market-1", packet)
        packet["analysis"] = {"basis_sha256": baseline["basis_sha256"], "method": "fixture reviewed",
                              "environment": "Brief recovery", "relationship": "Both series rose",
                              "locator": "review appendix 2", "available_at": CLOSE,
                              "received_at": CLOSE, "read_at": LATE}
        result = self.market_card("market-2", packet)
        self.assertIsNone(result["comparison"]["analysis"])
        self.assertIn("analysis_unavailable_at_cutoff", result["uncertainty"])
        self.assertEqual(result["inputs"], baseline["inputs"])

    def test_market_scope_is_a_collection_of_permanent_ids(self):
        with self.assertRaisesRegex(ValueError, "invalid trusted scope"):
            self.market_card("bad-scope", market_packet(), resolve_scope=lambda ref, at: SECURITY)

    def test_market_refuses_duplicate_timestamp_conflicts_and_exponential_price(self):
        packet = market_packet()
        packet["series"][BENCHMARK]["observations"].append(point(MID, "224.01"))
        packet["series"][SECURITY]["observations"].append(point(CLOSE, "1e3"))
        result = self.market_card("invalid", packet)
        self.assertEqual(result["inputs"], {})
        self.assertTrue(any("duplicate market timestamp" in reason for reason in result["uncertainty"]))
        self.assertTrue(any("decimal text" in reason for reason in result["uncertainty"]))
        self.assertFalse(result["comparison"]["usable"])

    def test_install_and_snapshot_respect_caller_transaction(self):
        self.db.execute("CREATE TABLE caller_changes (value TEXT)")
        self.db.execute("INSERT INTO caller_changes VALUES ('pending')")
        context.install(self.db)
        self.market_card("rollback", market_packet())
        self.assertTrue(self.db.in_transaction)
        self.db.rollback()
        self.assertIsNone(context.read_snapshot(self.db, "market", "rollback"))
        self.assertEqual(self.db.execute("SELECT value FROM caller_changes").fetchall(), [])

    def test_tampered_snapshot_is_reported(self):
        self.market_card("corrupt", market_packet())
        self.db.execute("UPDATE inv_context_snapshots SET body = '{}' WHERE snapshot_id = 'corrupt'")
        with self.assertRaisesRegex(ValueError, "corrupt context snapshot"):
            context.read_snapshot(self.db, "market", "corrupt")

    def test_exact_repeat_of_a_revision_is_not_a_fork(self):
        first = indicator()
        second = indicator(rev="v2", parent="v1", published=MID, available=MID, received=MID, read=MID)
        copy_of_second = copy.deepcopy(second)
        records = resolver(second, first, copy_of_second)
        result = context.macro_context("Q", pins(second), as_of=CLOSE, resolve=records)
        self.assertEqual([f["evidence"]["revision_id"] for f in result["facts"]], ["v2"])
        copy_of_second["data"]["value"] = "5.00"
        conflict = context.macro_context("Q", pins(second), as_of=CLOSE, resolve=records)
        self.assertEqual(conflict["facts"], [])
        self.assertIn({"reason": "revision_conflict", "ref": "indicator"}, conflict["gaps"])

    def test_same_located_excerpt_cannot_supply_both_sides_under_aliases(self):
        disclosure = company_finding("official", "customers")
        mirror = dict(disclosure, id="alias", source="fixture://mirror")
        with self.assertRaisesRegex(ValueError, "same item"):
            context.company_context(
                SECURITY, pins(disclosure, mirror), as_of=MID, resolve=resolver(disclosure, mirror),
                hypotheses=[{"statement": "Concentration is falling", "support": ["official"],
                             "against": ["alias"], "falsifier": "Largest customer share rises"}])

    def test_day_event_groups_other_instants_in_its_source_timezone(self):
        primary = event("earnings", occurred="2025-01-06", precision="day")
        primary["data"]["source_timezone"] = "America/New_York"
        same = event("contract", occurred="2025-01-07T04:59:59Z", precision="second",
                     published=NEXT, available=NEXT, received=NEXT, read=NEXT)
        other = event("later", occurred="2025-01-07T05:00:00Z", precision="second",
                      published=NEXT, available=NEXT, received=NEXT, read=NEXT)
        card = self.event_card("day", primary, same, other, as_of=AFTER, related=["contract", "later"])
        self.assertEqual([row["id"] for row in card["events"]], ["earnings", "contract"])
        self.assertIn("contemporaneous_events", card["limitations"])

    def test_revision_advancing_a_future_announcement_is_not_lost(self):
        scheduled = event("earnings", occurred=NEXT)
        actual = event("earnings", rev="v2", parent="v1", occurred=MID, published=MID,
                       available=MID, received=MID, read=MID)
        old = self.event_card("scheduled", scheduled, actual, as_of=OPEN)
        current = self.event_card("occurred", scheduled, actual, as_of=CLOSE)
        self.assertEqual(old["events"], [])
        self.assertEqual(current["announcements"], old["announcements"])
        self.assertEqual([e["evidence"]["revision_id"] for e in current["events"]], ["v2"])
        self.assertEqual(context.read_snapshot(self.db, "event", "scheduled"), old)

    def test_market_review_cannot_predate_the_evidence_it_describes(self):
        packet = market_packet()
        packet["series"][SECURITY]["observations"][-1].update(
            available_at=CLOSE, received_at=CLOSE, read_at=CLOSE)
        inputs = self.market_card("basis", packet)
        packet["analysis"] = {"basis_sha256": inputs["basis_sha256"], "method": "paired",
                              "environment": "Recovery", "relationship": "Both rose",
                              "locator": "review", "available_at": MID, "received_at": MID,
                              "read_at": CLOSE}
        result = self.market_card("early", packet)
        self.assertIsNone(result["comparison"]["analysis"])
        self.assertIn("analysis_predates_inputs", result["uncertainty"])
        packet["analysis"].update(available_at=CLOSE, received_at=CLOSE)
        accepted = self.market_card("at-cutoff", packet)
        self.assertEqual(accepted["environment"]["description"], "Recovery")

    def test_event_retains_source_clock_for_replaying_the_local_day(self):
        primary = event("earnings", occurred="2025-01-06", precision="day")
        card = self.event_card("local-day", primary)
        record = context.read_snapshot(self.db, "event", "local-day")
        evidence_row = record["events"][0]["evidence"]
        self.assertEqual(evidence_row["published_at"], "2025-01-06T15:00:00.000000+00:00")
        self.assertEqual(evidence_row.get("source_clocks", {}).get("published_at"), OPEN)
        self.assertEqual(record, card)

    def test_day_event_cannot_infer_local_midnight_from_unknown_offset(self):
        primary = event("earnings", occurred="2025-01-06", precision="day",
                        published="2025-01-06T15:00:00-00:00")
        with self.assertRaises(ValueError):
            self.event_card("unknown-zone", primary)
        self.assertIsNone(context.read_snapshot(self.db, "event", "unknown-zone"))

    def test_context_rejects_market_value_with_unknown_currency(self):
        packet = market_packet()
        for series in packet["series"].values():
            for row in series["observations"]:
                row["currency"] = "UNK"
        card = self.market_card("unknown-currency", packet)
        self.assertFalse(card["comparison"]["usable"])
        self.assertEqual(card["inputs"], {})

    def test_future_indicator_period_cannot_substantiate_a_current_change(self):
        future = indicator()
        future["data"]["period"] = ("2026-01-01", "2026-03-31")
        result = context.macro_context("Q", pins(future), as_of=CLOSE, resolve=resolver(future),
                                       paths=[path("Industry", ["indicator"])])
        self.assertIn({"reason": "future_indicator_period", "ref": "indicator"}, result["gaps"])
        self.assertEqual(result["transmission"][0]["effect"], "unknown")
