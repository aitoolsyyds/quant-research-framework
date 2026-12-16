import json
import unittest

from domains.data_support import universe
from domains.data_support.universe import (
    build_universe_snapshot,
    market_session,
    resolve_security,
    security_master,
)


T = "2026-03-06T15:00:00Z"
BEFORE = "2026-03-01T00:00:00Z"
AFTER = "2026-03-09T13:30:00Z"


def mapping(security_id, **changes):
    return dict({
        "source": "feed-a", "source_id": security_id, "record_id": security_id, "version": "v1",
        "security_id": security_id, "market": "XNAS", "asset_type": "common_stock",
        "symbol": security_id, "available_at": BEFORE, "valid_from": BEFORE, "valid_to": None,
    }, **changes)


def history(security_id, **changes):
    return dict({
        "source": "listing-feed", "record_id": security_id, "version": "v1", "security_id": security_id,
        "market": "XNAS", "asset_type": "common_stock", "available_at": BEFORE, "valid_from": BEFORE,
        "listing_status": "listed",
    }, **changes)


def scope(*security_ids, **changes):
    return dict({
        "version": "nasdaq-common-v1", "data_version": "frozen-v1", "available_at": BEFORE,
        "market": "XNAS", "asset_types": ["common_stock"], "candidate_ids": list(security_ids),
        "candidate_set_complete": True,
    }, **changes)


def snapshot(records, policy, at=T, **options):
    return build_universe_snapshot({"version": "frozen-v1", "records": records}, policy, at, **options)


def session(day, opening, closing, half_day=False):
    return {"date": day, "open": f"{day}T{opening}", "close": f"{day}T{closing}", "half_day": half_day}


# Fixed session expectations transcribed from test_gateway_calendars.py in the
# project's Vibe source snapshot (tools/four_project_sources/vibe/agent/tests).
# SHA-256: 8a995c31da135ff49730aa8779751c4562187df80f44b49e130194c858e472dc
# The release timing and deliberately partial coverage are test metadata.
CALENDAR = {
    "market": "XNYS", "version": "fixed-xnys-v1", "available_at": BEFORE,
    "timezone": "America/New_York", "source": "vibe/agent/tests/test_gateway_calendars.py",
    "coverage_start": "2026-03-06", "coverage_end": "2026-11-27",
    "closed_dates": ["2026-03-07", "2026-03-08", "2026-11-26"],
    "sessions": [
        session("2026-03-06", "09:30:00-05:00", "16:00:00-05:00"),
        session("2026-03-09", "09:30:00-04:00", "16:00:00-04:00"),
        session("2026-11-27", "09:30:00-05:00", "13:00:00-05:00", True),
    ],
}


class SecurityIdentityTests(unittest.TestCase):
    def test_D09_05_ok(self):
        records = [
            mapping("a", symbol="DUAL", name="Same Name", share_class="A"),
            mapping("b", symbol="DUAL.B", name="Same Name", share_class="B",
                    corporate_action={"type": "rename", "former_symbol": "OLD.B"}),
            mapping("c", symbol="DUAL", name="Same Name", market="XNYS"),
            mapping("d", symbol="DUAL", market="XNAS", source="feed-b"),
        ]
        out = security_master(json.loads(json.dumps(records)), T)
        self.assertEqual({r["security_id"] for r in out["records"]}, {"a", "b", "c", "d"})
        self.assertEqual(out["records"][1]["corporate_action"]["former_symbol"], "OLD.B")
        self.assertEqual(out["issues"], [
            {"code": "symbol_conflict", "key": ["XNAS", "DUAL"], "security_ids": ["a", "d"]},
        ])
        name_collision = resolve_security(records, T, symbol="DUAL", market="XNAS")
        self.assertEqual((name_collision["status"], name_collision["candidate_ids"]), ("unknown", ["a", "d"]))
        other_market = resolve_security(records, T, symbol="DUAL", market="XNYS")
        self.assertEqual(other_market["security_id"], "c")
        self.assertEqual(resolve_security(records, T, source="feed-a", symbol="DUAL.B")["security_id"], "b")

    def test_D09_05_error(self):
        records = [
            mapping("a", source_id="100"),
            mapping("b", source="feed-b", source_id="100"),
        ]
        with self.assertRaisesRegex(ValueError, "requires source"):
            resolve_security(records, T, source_id="100")
        self.assertEqual(resolve_security(records, T, source="feed-a", source_id="100")["security_id"], "a")
        self.assertEqual(resolve_security(records, T, source="feed-b", source_id="100")["security_id"], "b")
        missing = resolve_security(records, T, source="feed-c", source_id="100")
        self.assertEqual((missing["status"], missing["security_id"]), ("unknown", None))

    def test_D09_05_acceptance(self):
        shared_terms = {"underlying_id": "a", "right": "call", "strike": "12.50", "multiplier": 100}
        records = [
            mapping("a", symbol="REUSED", valid_to=AFTER),
            mapping("b", symbol="REUSED", available_at=AFTER, valid_from=AFTER),
            mapping("call-mar", asset_type="option", market="XOPR", symbol="OPT-MAR",
                    option=dict(shared_terms, expiry="2026-03-20")),
            mapping("call-apr", asset_type="option", market="XOPR", symbol="OPT-APR",
                    option=dict(shared_terms, expiry="2026-04-17")),
        ]
        self.assertEqual(resolve_security(records, T, symbol="REUSED")["security_id"], "a")
        self.assertEqual(resolve_security(records, AFTER, symbol="REUSED")["security_id"], "b")
        march = resolve_security(records, T, symbol="OPT-MAR", market="XOPR")
        april = resolve_security(records, T, symbol="OPT-APR", market="XOPR")
        self.assertEqual((march["security_id"], april["security_id"]), ("call-mar", "call-apr"))
        self.assertEqual([r["records"][0]["option"]["expiry"] for r in (march, april)],
                         ["2026-03-20", "2026-04-17"])
        self.assertEqual(security_master(records, T)["issues"], [])

    def test_retroactive_close_selects_revision_before_applying_interval(self):
        old = mapping("a", symbol="OLD")
        revision = dict(old, version="v2", available_at=AFTER, valid_to=T)
        rename = mapping("a", record_id="renamed", symbol="NEW", available_at=AFTER, valid_from=AFTER)
        records = [revision, old, rename]
        self.assertEqual(resolve_security(records, T, symbol="OLD")["security_id"], "a")
        self.assertEqual(resolve_security(records, AFTER, symbol="OLD")["reason"], "no_visible_mapping")
        self.assertEqual(resolve_security(records, AFTER, symbol="NEW")["security_id"], "a")
        self.assertEqual(resolve_security([old], AFTER, symbol="OLD")["security_id"], "a")

    def test_conflicting_revisions_same_instant_have_no_arbitrary_winner(self):
        old = mapping("a", symbol="XYZ")
        revision = dict(old, version="v2", available_at=T)
        conflict = dict(revision, version="v3", available_at="2026-03-06T10:00:00-05:00", security_id="b")
        forward = resolve_security([old, revision, conflict], T, symbol="XYZ")
        reverse = resolve_security([conflict, revision, old], T, symbol="XYZ")
        self.assertEqual(forward, reverse)
        self.assertEqual((forward["status"], forward["reason"]), ("unknown", "revision_conflict"))
        self.assertEqual({r["security_id"] for r in forward["issues"][0]["alternatives"]}, {"a", "b"})

    def test_same_source_id_conflict_and_invalid_contract(self):
        rows = [mapping("a", source_id="100"), mapping("b", source_id="100")]
        self.assertEqual(resolve_security(rows, T, source="feed-a", source_id="100")["reason"],
                         "source_id_conflict")
        invalid = mapping("op", asset_type="option", option={
            "underlying_id": "a", "expiry": "2026-03-20", "right": "call", "strike": "12.50",
            "multiplier": 0,
        })
        with self.assertRaisesRegex(ValueError, "strike or multiplier"):
            security_master([invalid], T)

    def test_conflicting_option_terms_block_lookup(self):
        terms = {"underlying_id": "a", "expiry": "2026-03-20", "right": "call",
                 "strike": "12.50", "multiplier": 100}
        base = mapping("op", asset_type="option", option=terms)
        other = dict(base, source="feed-b", option=dict(terms, multiplier=50))
        result = resolve_security([base, other], T, source="feed-a", symbol="op")
        self.assertEqual((result["status"], result["reason"]), ("unknown", "instrument_conflict"))

    def test_future_or_unproven_identity_does_not_escape(self):
        base = mapping("a", received_at=AFTER, processed_at=AFTER)
        future_only = mapping("b", available_at=AFTER)
        undated = mapping("c", available_at=None)
        out = security_master([base, future_only, undated], T)
        self.assertEqual([row["security_id"] for row in out["records"]], ["a"])
        self.assertNotIn("received_at", out["records"][0])
        self.assertEqual(security_master([base], T, replay=True)["records"], [])
        self.assertEqual(security_master([base], AFTER, replay=True)["records"][0]["processed_at"], AFTER)

    def test_replay_ignores_unreceived_payload_then_checks_clock(self):
        damaged = mapping("a", received_at=AFTER, processed_at=T)
        self.assertEqual(security_master([damaged], T, replay=True)["records"], [])
        with self.assertRaisesRegex(ValueError, "processed_at precedes received_at"):
            security_master([damaged], AFTER, replay=True)

    def test_exact_duplicates_idempotent_and_input_unmodified(self):
        row = mapping("a", corporate_action={"former_symbol": "OLD"})
        result = security_master([row, row], T)
        self.assertEqual(len(result["records"]), 1)
        result["records"][0]["corporate_action"]["former_symbol"] = "other"
        self.assertEqual(row["corporate_action"]["former_symbol"], "OLD")

    def test_identity_requires_aware_clock_and_valid_interval(self):
        with self.assertRaisesRegex(ValueError, "UTC offset"):
            security_master([], "2026-03-06T15:00:00")
        with self.assertRaisesRegex(ValueError, "later than"):
            security_master([mapping("a", valid_to=BEFORE)], T)


class CalendarTests(unittest.TestCase):
    def test_reject_wrong_new_york_offset_on_either_clock_in_entire_release(self):
        for fields in (("open", "close"), ("open",), ("close",)):
            release = json.loads(json.dumps(CALENDAR))
            row = release["sessions"][1]
            for field in fields:
                row[field] = row[field].replace("-04:00", "-05:00")
            with self.subTest(fields=fields), self.assertRaisesRegex(ValueError, "America/New_York"):
                market_session([release], "XNYS", "2026-03-09", as_of=T)
        with self.assertRaisesRegex(ValueError, "America/New_York"):
            market_session([release], "XNYS", "2026-03-06", as_of=T, version=release["version"])

    def test_reject_nonexistent_local_time_wrong_close_date_and_unknown_zone(self):
        gap = session("2026-03-08", "02:30:00-05:00", "16:00:00-04:00")
        overnight = dict(CALENDAR["sessions"][0], close="2026-03-07T16:00:00-05:00")
        for change in (dict(sessions=[gap], closed_dates=[]), dict(sessions=[overnight]),
                       dict(timezone="Unknown/Zone")):
            with self.subTest(change=change), self.assertRaises(ValueError):
                market_session([dict(CALENDAR, **change)], "XNYS", "2026-03-06", as_of=T)

    def test_D09_06_ok(self):
        result = market_session([CALENDAR], "XNYS", "2026-03-06", as_of=T)
        self.assertEqual(result["status"], "open")
        self.assertEqual(result["timezone"], "America/New_York")
        self.assertEqual(result["version"], "fixed-xnys-v1")
        self.assertEqual(result["session"]["open"], "2026-03-06T09:30:00-05:00")
        self.assertEqual(result["session"]["close_utc"], "2026-03-06T21:00:00+00:00")
        self.assertFalse(result["session"]["half_day"])
        self.assertEqual(json.loads(json.dumps(result)), result)

    def test_D09_06_error(self):
        result = market_session([CALENDAR], "XNAS", "2026-03-06", as_of=T)
        self.assertEqual((result["status"], result["reason"], result["session"]),
                         ("unknown", "no_visible_calendar", None))
        self.assertEqual(result["market"], "XNAS")

    def test_D09_06_acceptance(self):
        march6 = market_session([CALENDAR], "XNYS", "2026-03-06", as_of=T)
        march9 = market_session([CALENDAR], "XNYS", "2026-03-06", as_of=T, next_session=True)
        self.assertEqual(march6["session"]["open_utc"], "2026-03-06T14:30:00+00:00")
        self.assertEqual(march9["session"]["open_utc"], "2026-03-09T13:30:00+00:00")
        self.assertEqual(march9["session"]["close_utc"], "2026-03-09T20:00:00+00:00")
        holiday = market_session([CALENDAR], "XNYS", "2026-11-26", as_of=T)
        self.assertEqual((holiday["status"], holiday["session"]), ("closed", None))
        half_day = market_session([CALENDAR], "XNYS", "2026-11-26", as_of=T, next_session=True)
        self.assertTrue(half_day["session"]["half_day"])
        self.assertEqual(half_day["session"]["open_utc"], "2026-11-27T14:30:00+00:00")
        self.assertEqual(half_day["session"]["close"], "2026-11-27T13:00:00-05:00")
        self.assertEqual(half_day["session"]["close_utc"], "2026-11-27T18:00:00+00:00")

    def test_calendar_revisions_and_pins_respect_public_and_replay_cutoffs(self):
        edit = dict(CALENDAR, version="fixed-xnys-v2", available_at=T, received_at=AFTER, processed_at=AFTER,
                    sessions=CALENDAR["sessions"][1:], closed_dates=[*CALENDAR["closed_dates"], "2026-03-06"])
        base = dict(CALENDAR, received_at=BEFORE, processed_at=BEFORE)
        releases = [edit, base]
        lookup = {"market": "XNYS", "session_date": "2026-03-06"}
        self.assertEqual(market_session(releases, **lookup, as_of="2026-03-06T14:59:59Z")["status"], "open")
        self.assertEqual(market_session(releases, **lookup, as_of=T)["status"], "closed")
        self.assertEqual(market_session(releases, **lookup, as_of=T, version=base["version"])["status"], "open")
        self.assertEqual(market_session(releases, **lookup, as_of=T, replay=True)["status"], "open")
        self.assertEqual(market_session(releases, **lookup, as_of=AFTER, replay=True)["status"], "closed")
        pin = market_session(releases, **lookup, as_of="2026-03-06T14:59:59Z", version=edit["version"])
        self.assertEqual(pin["reason"], "no_visible_calendar")

    def test_calendar_gaps_do_not_become_holidays_or_skip_to_a_later_session(self):
        edit = dict(CALENDAR, closed_dates=["2026-03-07", "2026-11-26"])
        gap = market_session([edit], "XNYS", "2026-03-06", as_of=T, next_session=True)
        self.assertEqual((gap["status"], gap["reason"], gap["gap_date"]), ("unknown", "calendar_gap", "2026-03-08"))
        gap = market_session([edit], "XNYS", "2026-03-08", as_of=T)
        self.assertEqual((gap["status"], gap["reason"]), ("unknown", "calendar_gap"))
        outside = market_session([edit], "XNYS", "2026-11-27", as_of=T, next_session=True)
        self.assertEqual((outside["status"], outside["reason"]), ("unknown", "outside_calendar_coverage"))

    def test_calendar_conflicting_versions_and_invalid_clocks(self):
        lookup = {"market": "XNYS", "session_date": "2026-03-06", "as_of": T}
        edit = dict(CALENDAR, source="conflicting-source", available_at=T)
        clash = market_session([edit, CALENDAR], **lookup, version=CALENDAR["version"])
        self.assertEqual(clash["reason"], "calendar_version_conflict")
        clash = market_session([dict(edit, available_at=BEFORE), CALENDAR], **lookup)
        self.assertEqual(clash["reason"], "calendar_revision_conflict")
        row = session("2026-03-06", "09:30:00", "16:00:00-05:00")
        with self.assertRaisesRegex(ValueError, "UTC offset"):
            market_session([dict(CALENDAR, sessions=[row])], **lookup)
        with self.assertRaisesRegex(ValueError, "conflicting session date"):
            market_session([dict(CALENDAR, closed_dates=["2026-03-06"])], **lookup)


class RocIdentityTests(unittest.TestCase):
    # Synthetic gap key and stock-table evidence, following roc_identity.py.
    def setUp(self):
        self.at = "2026-03-09T20:00:00Z"
        self.row = dict(security_id="SHARADAR:7", observation_date="2026-03-06",
                        permaticker="7", ticker="OLD", api_ticker="NEW")
        self.proof = dict(source="SHARADAR", table="stocks", permaticker="7", ticker="NEW",
                          security_id="SHARADAR:7", observation_date="2026-03-06", market="XNYS",
                          verified=True, evidence_ref="fixture/tickers/7", available_at=AFTER)
        self.identity = mapping("SHARADAR:7", source="SHARADAR", source_id="7", market="XNYS",
                                symbol="OLD", valid_to=AFTER)

    def adapt(self, **changes):
        args = dict(rows=[self.row], records=[self.identity], at=self.at,
                    evidence=[self.proof], calendars=[CALENDAR])
        return universe.adapt_roc_identity(**(args | changes))

    def test_actual_key_and_historical_symbol_survive_reuse_and_rename(self):
        renamed = dict(self.identity, record_id="new", symbol="NEW", available_at=AFTER,
                       valid_from=AFTER, valid_to=None)
        reused = dict(renamed, record_id="reused", symbol="OLD", source_id="8", security_id="SHARADAR:8")
        later = dict(self.row, observation_date="2026-03-09", ticker="NEW", permaticker=7)
        proof = dict(self.proof, observation_date=later["observation_date"])
        result = self.adapt(rows=[self.row, later], evidence=[proof, self.proof],
                            records=[renamed, reused, self.identity])
        self.assertEqual([(r["security_id"], r["observation_date"], r["symbol"]) for r in result],
                         [("SHARADAR:7", "2026-03-06", "OLD"), ("SHARADAR:7", "2026-03-09", "NEW")])
        self.assertEqual(result[0]["evidence_ref"], "fixture/tickers/7")
        self.assertEqual(result[0]["calendar_version"], CALENDAR["version"])
        self.assertEqual(result[1]["record_id"], "new")
        self.assertEqual(json.loads(json.dumps(result)), result)

    def test_source_evidence_must_be_visible_and_match_the_observation(self):
        for changes in (dict(verified=1), dict(evidence_ref=" "), dict(available_at=None),
                        dict(available_at="2026-03-09T20:00:01Z"), dict(source="other"),
                        dict(table="fundamentals"), dict(permaticker="8"), dict(ticker="OTHER"),
                        dict(security_id="SHARADAR:8"), dict(observation_date="2026-03-09"),
                        dict(market="XNAS")):
            with self.subTest(changes=changes), self.assertRaises(ValueError):
                self.adapt(evidence=[self.proof | changes])
        with self.assertRaisesRegex(ValueError, "evidence"):
            self.adapt(evidence=[])

    def test_candidate_can_use_independent_permaticker_but_not_a_missing_source(self):
        candidate = dict(security_id="SHARADAR:7", observation_date="2026-03-06", api_ticker="NEW")
        result = self.adapt(rows=[candidate])
        self.assertEqual((result[0]["permaticker"], result[0]["symbol"]), ("7", "OLD"))
        for field in ("source", "table", "permaticker", "ticker", "verified", "evidence_ref",
                      "security_id", "observation_date", "available_at", "market"):
            missing = dict(self.proof)
            del missing[field]
            with self.subTest(field=field), self.assertRaises(ValueError):
                self.adapt(rows=[candidate], evidence=[missing])

    def test_conflicting_source_metadata_and_incomplete_records_fail_explicitly(self):
        for change in (dict(source="other"), dict(table="funds"), dict(market="XNAS"),
                       dict(evidence_ref="fixture/tickers/8"), dict(verified=1)):
            with self.subTest(change=change), self.assertRaisesRegex(ValueError, "evidence"):
                self.adapt(rows=[self.row | change])
        for field in ("record_id", "version", "valid_from"):
            incomplete = dict(self.identity)
            del incomplete[field]
            with self.subTest(field=field), self.assertRaisesRegex(ValueError, field):
                self.adapt(records=[incomplete])
        with self.assertRaises(ValueError):
            self.adapt(evidence=None)

    def test_evidence_interval_must_include_the_observation_close_if_supplied(self):
        close = "2026-03-06T21:00:00Z"
        active = dict(self.proof, valid_from=close, valid_to=AFTER)
        self.assertEqual(self.adapt(evidence=[active]), self.adapt())
        for changes in (dict(valid_from=AFTER), dict(valid_from=BEFORE, valid_to=close),
                        dict(valid_to=AFTER)):
            with self.subTest(changes=changes), self.assertRaises(ValueError):
                self.adapt(evidence=[self.proof | changes])

    def test_mapping_cannot_contradict_the_stock_table(self):
        for change in (dict(permaticker="8"), dict(verified=False), dict(asset_type="option")):
            with self.subTest(change=change), self.assertRaises(ValueError):
                self.adapt(records=[self.identity | change])

    def test_api_ticker_is_unique_per_day_even_if_historical_symbols_differ(self):
        second = dict(security_id="SHARADAR:8", permaticker="8")
        rows = [self.row, dict(self.row, **second, ticker="ALT")]
        proof = dict(self.proof, **second, evidence_ref="fixture/tickers/8")
        record = dict(self.identity, record_id="other", source_id="8", symbol="ALT",
                      security_id="SHARADAR:8")
        with self.assertRaises(ValueError):
            self.adapt(rows=rows, records=[self.identity, record], evidence=[self.proof, proof])

    def test_bad_keys_cannot_be_repaired_by_symbol_or_modeled_time(self):
        for changes in (dict(permaticker=True), dict(permaticker=7.0), dict(permaticker="07"),
                        dict(permaticker="8"), dict(security_id="other:7"), dict(api_ticker=None),
                        dict(ticker="NEW"), dict(observation_date=None), dict(observation_date="20260306")):
            with self.subTest(changes=changes), self.assertRaises(ValueError):
                self.adapt(rows=[self.row | changes])
        with self.assertRaises(ValueError):
            self.adapt(rows=[dict(self.row, cutoff_utc=BEFORE, strict_known_at_proven=False)],
                       evidence=[], records=[])

    def test_require_one_to_one_in_both_directions(self):
        for changes in (dict(rows=[self.row, self.row]), dict(evidence=[self.proof, self.proof]),
                        dict(evidence=[self.proof, dict(self.proof, observation_date="2026-03-09")])):
            with self.subTest(changes=changes), self.assertRaises(ValueError):
                self.adapt(**changes)
        for other in (dict(security_id="SHARADAR:8", symbol="OTHER"),
                      dict(source_id="8", symbol="OTHER"),
                      dict(source_id="8", security_id="SHARADAR:8"), {}):
            with self.subTest(other=other), self.assertRaises(ValueError):
                self.adapt(records=[self.identity, dict(self.identity, record_id="collision", **other)])

    def test_as_of_revision_before_interval_and_no_ambiguous_fallback(self):
        closed = dict(self.identity, version="v2", valid_to="2026-03-06T21:00:00Z",
                      available_at="2026-03-09T20:00:01Z")
        self.assertEqual(self.adapt(records=[closed, self.identity]), self.adapt())
        with self.assertRaises(ValueError):
            self.adapt(records=[closed, self.identity], at=closed["available_at"])
        for changes in (dict(source="other"), dict(source_id="8"), dict(security_id="SHARADAR:8"),
                        dict(market="XNAS"), dict(valid_from=AFTER, valid_to=None),
                        dict(available_at=None), dict(available_at=closed["available_at"])):
            with self.subTest(changes=changes), self.assertRaises(ValueError):
                self.adapt(records=[self.identity | changes])
        with self.assertRaises(ValueError):
            self.adapt(records=[self.identity, dict(self.identity, version="v2", symbol="OTHER")])

    def test_require_observed_session_with_a_visible_close(self):
        for day in ("2026-03-07", "2026-03-10", "2026-11-27"):
            with self.subTest(day=day), self.assertRaises(ValueError):
                self.adapt(rows=[dict(self.row, observation_date=day)],
                           evidence=[dict(self.proof, observation_date=day)],
                           records=[dict(self.identity, valid_to=None)])
        with self.assertRaises(ValueError):
            self.adapt(calendars=[])

    def test_lag_endpoint_if_supplied_also_needs_a_prior_session_and_the_same_id(self):
        row = dict(self.row, observation_date="2026-03-09", lag_day="2026-03-06")
        proof = dict(self.proof, observation_date="2026-03-09")
        record = dict(self.identity, valid_to=None)
        args = dict(evidence=[proof], records=[record])
        self.assertEqual(self.adapt(rows=[row], **args)[0]["symbol"], "OLD")
        for lag in ("2026-03-07", "2026-03-09", "2026-11-27", None):
            with self.subTest(lag=lag), self.assertRaises(ValueError):
                self.adapt(rows=[dict(row, lag_day=lag)], **args)
        with self.assertRaises(ValueError):
            self.adapt(rows=[row], evidence=[proof], records=[dict(record, valid_from=AFTER)])

    def test_replay_requires_all_three_clocks(self):
        clocks = dict(received_at=AFTER, processed_at=self.at)
        args = dict(records=[self.identity | clocks], evidence=[self.proof | clocks],
                    calendars=[CALENDAR | clocks], replay=True)
        self.assertEqual(self.adapt(**args)[0]["symbol"], "OLD")
        for name in ("records", "evidence", "calendars"):
            late = dict(args[name][0], processed_at="2026-03-09T20:00:01Z")
            with self.subTest(name=name), self.assertRaises(ValueError):
                self.adapt(**(args | {name: [late]}))


class EligibilityTests(unittest.TestCase):
    def test_D09_07_ok(self):
        rows = [
            history("member", memberships={"IDX": True}),
            history("nonmember", memberships={"IDX": False}),
            history("membership-missing"),
            history("wrong-exchange", market="XNYS", memberships={"IDX": True}),
            history("wrong-asset", asset_type="etf", memberships={"IDX": True}),
        ]
        roster = scope(*(row["security_id"] for row in rows), "absent", membership="IDX")
        out = snapshot(rows, roster)
        self.assertEqual(out["scope_version"], roster["version"])
        self.assertEqual(out["data_version"], roster["data_version"])
        self.assertEqual(out["coverage"], {
            "candidate_total": 6, "candidate_set_complete": True, "known": 4,
            "eligible": 1, "excluded": 3, "unknown": 2,
        })
        self.assertEqual([r["security_id"] for r in out["eligible"]], ["member"])
        self.assertEqual({r["reason"] for r in out["excluded"]},
                         {"not_a_member", "market_mismatch", "asset_type_mismatch"})
        self.assertEqual({r["reason"] for r in out["unknown"]}, {"membership_unknown", "no_visible_history"})
        self.assertEqual(out, json.loads(json.dumps(out)))
        self.assertEqual(out, snapshot(list(reversed(rows)), dict(roster, candidate_ids=roster["candidate_ids"][::-1])))

    def test_D09_07_error(self):
        late = history("modern-listed", available_at=AFTER)
        undated = history("timing-unproven", available_at=None)
        historical_scope = scope("modern-listed", "timing-unproven", candidate_set_complete=False)
        out = snapshot([late, undated, history("outside-roster")], historical_scope)
        self.assertFalse(out["coverage"]["candidate_set_complete"])
        self.assertEqual((out["coverage"]["candidate_total"], out["coverage"]["known"]), (2, 0))
        self.assertEqual([r["security_id"] for r in out["unknown"]], ["modern-listed", "timing-unproven"])
        self.assertEqual([r["evidence"] for r in out["unknown"]], [[], []])
        self.assertEqual((out["eligible"], out["excluded"]), ([], []))
        later_roster = snapshot([late], scope("modern-listed", available_at=AFTER))
        self.assertEqual(later_roster["reason"], "no_visible_scope")
        self.assertIsNone(later_roster["coverage"]["candidate_total"])
        self.assertNotIn("modern-listed", json.dumps(later_roster))

    def test_D09_07_acceptance(self):
        rows = [
            history("old"),
            history("old", version="v2", valid_from=AFTER, available_at=AFTER,
                    listing_status="delisted"),
            history("new", record_id="new-prelisting", valid_to=AFTER, listing_status="not_yet_listed"),
            history("new", valid_from=AFTER, available_at=AFTER),
            history("yet-unknown", valid_from=AFTER, available_at=AFTER),
        ]
        frozen = scope("old", "new", "yet-unknown")
        at_t = snapshot(rows, frozen)
        self.assertEqual([r["security_id"] for r in at_t["eligible"]], ["old"])
        self.assertEqual(at_t["eligible"][0]["evidence"][0]["version"], "v1")
        self.assertNotIn(AFTER, json.dumps(at_t["eligible"]))
        self.assertEqual([r["reason"] for r in at_t["excluded"]], ["not_yet_listed"])
        self.assertEqual([r["security_id"] for r in at_t["unknown"]], ["yet-unknown"])
        at_delisting = snapshot(rows, frozen, AFTER)
        self.assertEqual([r["security_id"] for r in at_delisting["eligible"]], ["new", "yet-unknown"])
        self.assertEqual([(r["security_id"], r["reason"]) for r in at_delisting["excluded"]], [("old", "delisted")])
        expanded = rows + [history("fund", asset_type="etf"), history("contract", asset_type="option")]
        self.assertEqual(snapshot(expanded, frozen), at_t)
        new_scope = scope("old", "new", "yet-unknown", "fund", "contract", version="expanded-v2",
                          asset_types=["common_stock", "etf", "option"])
        new_pool = snapshot(expanded, new_scope)
        self.assertEqual([r["security_id"] for r in new_pool["eligible"]], ["contract", "fund", "old"])
        self.assertNotEqual(new_pool["snapshot_sha256"], at_t["snapshot_sha256"])

    def test_revision_shortens_interval_and_sources_can_disagree(self):
        old = history("old")
        revised = dict(old, version="v2", available_at=AFTER, valid_to=T)
        alternate = history("other", source="another-feed", listing_status="delisted")
        result = snapshot([old, revised, history("other"), alternate], scope("old", "other"), AFTER)
        self.assertEqual([(r["security_id"], r["reason"]) for r in result["unknown"]],
                         [("old", "no_visible_history"), ("other", "history_conflict")])
        before = snapshot([old, revised], scope("old"))
        self.assertEqual([r["security_id"] for r in before["eligible"]], ["old"])
        self.assertEqual(before, snapshot([old], scope("old")))

    def test_replay_requires_visible_roster_and_processed_evidence(self):
        late = history("late", available_at="2026-03-06T14:05:00Z",
                       received_at="2026-03-06T14:12:00Z", processed_at="2026-03-06T14:13:00Z")
        query = "2026-03-06T14:06:00Z"
        replay_scope = scope("late", received_at=BEFORE, processed_at=BEFORE)
        self.assertEqual(snapshot([late], scope("late"), query, replay=True)["reason"], "no_visible_scope")
        self.assertEqual(snapshot([late], replay_scope, query)["coverage"]["eligible"], 1)
        self.assertEqual(snapshot([late], replay_scope, query, replay=True)["coverage"]["unknown"], 1)
        self.assertEqual(snapshot([late], replay_scope, late["received_at"], replay=True)["coverage"]["unknown"], 1)
        visible = snapshot([late], replay_scope, late["processed_at"], replay=True)
        self.assertEqual(visible["eligible"][0]["evidence"][0]["processed_at"], late["processed_at"])

    def test_roster_data_version_and_duplicate_ids(self):
        with self.assertRaisesRegex(ValueError, "data version does not match"):
            snapshot([], scope("a", data_version="another-dataset"))
        with self.assertRaisesRegex(ValueError, "duplicate candidate ID"):
            snapshot([], scope("a", "a"))

    def test_old_late_delivery_cannot_displace_newer_public_revision(self):
        old = history("a", received_at=T, processed_at=T)
        new = dict(old, version="v2", available_at="2026-03-05T00:00:00Z",
                   received_at="2026-03-05T01:00:00Z", processed_at="2026-03-05T01:00:00Z",
                   listing_status="delisted")
        out = snapshot([new, old], scope("a", received_at=BEFORE, processed_at=BEFORE), replay=True)
        self.assertEqual([r["reason"] for r in out["excluded"]], ["delisted"])


if __name__ == "__main__":
    unittest.main()
