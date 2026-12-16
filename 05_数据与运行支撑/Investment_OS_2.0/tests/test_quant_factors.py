"""Small invented observations only. Shared fixture constructors have no side effects."""
import unittest
from copy import deepcopy
from decimal import Decimal, localcontext

from domains.quant import factors as f
from domains.quant.evaluation import review_handoff


def t(day, time="21:06:00"):
    return f"2025-01-{day:02d}T{time}Z"


BEFORE, T, LATE = t(2), t(6), t(9)
CLEAN = dict(version="clean-1", clip=None, neutralize=False, standardize=False, percentile=False)
IDS = ("A", "B", "C", "D")


def definition(**changes):
    return dict(dict(name="Synthetic change", factor_id="change", formula="roc", formula_version="r1",
                     variables={"close": "px"}, direction="higher", window=1, horizon="1d",
                     source_ref="fixture/formula", scope="XNAS/common_stock", rationale="persistence",
                     test_plan="compare ranks", falsifier="reversed on untouched dates"), **changes)


def gp_definition(**changes):
    return definition(**dict(dict(name="Synthetic profitability", factor_id="profit", formula="gp_at",
                                  variables={"gross_profit": "gp", "assets": "at"}), **changes))


def scope(ids=IDS, **changes):
    return dict(dict(run_id="run-a", source_ref="fixture/scope", market="XNAS",
                     asset_types=["common_stock"], historical=True, version="pool-1", data_version="d1",
                     verified=True, evidence_ref="signed-roster", candidate_set_complete=True,
                     member_history_complete=True, delisting_history_complete=True,
                     published_at=BEFORE, available_at=BEFORE, candidate_ids=list(ids)), **changes)


def listing(sid, **changes):
    return dict(dict(source="fixture", source_id=sid, record_id="listing-"+sid, version="v1",
                     market="XNAS", asset_type="common_stock", security_id=sid, symbol="S"+sid,
                     listing_status="listed", sector="first" if sid in ("A", "B") else "second",
                     valid_from=BEFORE, published_at=BEFORE, available_at=BEFORE, verified=True,
                     evidence_ref="listing/"+sid), **changes)


def pool(ids=IDS, day=6):
    return f.historical_pool(scope(ids), [listing(k) for k in ids], as_of=t(day))


def record(sid, data, at=T, **changes):
    return dict(dict(key=sid, revision=1, published_at=at, available_at=at, effective_from=at,
                     evidence_ref="fixture/"+sid, verified=True, data_version="d1", data=data), **changes)


def calendar(day=6, **changes):
    prior = {6: 3, 13: 10, 20: 17}.get(day, day-1)
    return dict(dict(version="days-1", verified=True, source_ref="fixture/calendar", available_at=BEFORE,
                     close_at=changes.get("observation_date", t(day)[:10])+"T21:00:00Z",
                     observation_date=t(day)[:10], sessions=[t(prior)[:10], t(day)[:10]]), **changes)


def price(sid, last, day=6, **changes):
    return record(sid, dict(basis="split", currency="USD", dates=calendar(day)["sessions"],
                            values={"px": ["100", last]}), t(day), **changes)


def fiscal(sid, gp, assets="100"):
    return record(sid, dict(basis="fiscal", currency="USD", dates=["2024-12-31"], unit="currency",
                            fiscal_periods=["2024-FY"], values={"gp": [gp], "at": [assets]}))


def calculate(obs, *, spec=None, roster=None, day=6, cal=None, cleaning=CLEAN, batch_id=None):
    return f.compute_factor(f.freeze_factor(spec or definition()), roster or pool(day=day), obs,
                            calendar=cal or calendar(day), cleaning=cleaning, batch_id=batch_id or f"b-{day}",
                            code_version="fixture-code", valid_until=t(day+4))


def batch(day=6, last=(101, 102, 103, 104)):
    return calculate([price(k, value, day) for k, value in zip(IDS, last)], day=day)["batch"]


def other():
    return calculate([fiscal(k, i) for i, k in enumerate(IDS)], spec=gp_definition(),
                     cal=calendar(sessions=[]), batch_id="gp-1")["batch"]


class Factors(unittest.TestCase):
    def test_F03_01_ok(self):
        spec = f.freeze_factor(definition())
        self.assertEqual((spec["min_inputs"], spec["unit"], spec["effectiveness"]), (2, "percent", "unverified"))
        self.assertEqual(spec["expression"], "100*(close[t]/close[t-w]-1)")
        self.assertEqual(spec, f.freeze_factor(definition(), catalog=[spec]))
        self.assertEqual((spec["test_plan"], spec["falsifier"]),
                         ("compare ranks", "reversed on untouched dates"))

    def test_F03_01_error(self):
        initial = f.freeze_factor(definition())
        with self.assertRaisesRegex(ValueError, "conflict"):
            f.freeze_factor(gp_definition(name=initial["name"]), catalog=[initial])
        for changes in (dict(falsifier=""), dict(source_ref=""), dict(window=True),
                        dict(direction="risk"), dict(effectiveness="famous")):
            with self.subTest(changes=changes), self.assertRaises(ValueError):
                f.freeze_factor(definition(**changes))

    def test_F03_01_acceptance(self):
        spec = f.freeze_factor(definition())
        for changes in (dict(direction="lower"), dict(window=10)):
            with self.assertRaises(ValueError):
                f.freeze_factor(definition(**changes), catalog=[spec])
            revised = f.freeze_factor(definition(formula_version="r2", **changes), catalog=[spec])
            self.assertNotEqual(revised["sha256"], spec["sha256"])
        result = calculate([price("A", 125), price("B", None)])
        self.assertEqual(Decimal(result["details"]["A"]["raw_value"]), 25)
        self.assertEqual(result["details"]["B"]["reason"], "missing_value")
        self.assertEqual(result["batch"]["definition"], spec)

    def test_F03_02_ok(self):
        p = f.historical_pool(scope(), [listing("A"), listing("C", market="XNYS"),
                                        listing("D", asset_type="etf")], as_of=T)
        self.assertEqual(list(p["members"]), ["A"])
        self.assertEqual(p["coverage"]["excluded"], 2)
        self.assertEqual(p["unknown"][0]["security_id"], "B")
        self.assertEqual(p["limits"], ["unknown_eligibility"])

    def test_F03_02_error(self):
        limited = f.historical_pool(scope(delisting_history_complete=False, member_history_complete=False),
                                    [listing(k) for k in IDS], as_of=T)
        self.assertCountEqual(limited["limits"], ["delisting_history_complete", "member_history_complete"])
        for invalid in (scope(historical=False), scope(available_at=LATE), scope(verified=False),
                        scope(ids=["A", "A"])):
            with self.assertRaises(ValueError):
                f.historical_pool(invalid, [], as_of=T)

    def test_F03_02_acceptance(self):
        history = [listing("A", valid_to=LATE), listing("B", listing_status="not_yet_listed", valid_to=LATE),
                   listing("B", record_id="new", valid_from=LATE),
                   listing("A", version="v2", symbol="LATER", available_at=LATE, revised_at=LATE)]
        p = f.historical_pool(scope("AB"), history, as_of=T)
        self.assertEqual(p["members"]["A"]["symbol"], "SA")
        self.assertEqual(p["excluded"][0]["reason"], "not_yet_listed")
        old = price("A", 101)
        revised = price("A", 500, revision=2, revised_at=LATE)
        self.assertEqual(calculate([old], roster=p), calculate([revised, old], roster=p))

    def test_F03_03_ok(self):
        obs = [price(k, x) for k, x in zip(IDS, [99, 101, 102, 200])]
        result = calculate(obs, cleaning=dict(CLEAN, clip=["-2", "4"], neutralize=True,
                                              standardize=True, percentile=True))
        self.assertEqual(Decimal(result["details"]["D"]["raw_value"]), 100)
        self.assertEqual([r["score"] for r in result["batch"]["rows"]],
                         ["0.375000", "0.875000", "0.375000", "0.875000"])
        self.assertTrue(all(r["valid"] for r in result["details"].values()))

    def test_F03_03_error(self):
        missing = fiscal("A", None)
        short = price("B", 100)
        short["data"].update(dates=[T[:10]], values={"px": ["100"]})
        a = calculate([missing, fiscal("C", 5, 0)], spec=gp_definition(), cal=calendar(sessions=[]))
        b = calculate([short])
        self.assertEqual(a["details"]["A"]["reason"], "missing_value")
        self.assertEqual(a["details"]["C"]["reason"], "zero_denominator")
        self.assertEqual(b["details"]["B"]["reason"], "insufficient_window")
        self.assertTrue(all(r["score"] is None for r in a["batch"]["rows"]))

    def test_F03_03_acceptance(self):
        obs = [fiscal("A", 0), record("B", {"no_value_reason": "not_applicable"}),
               fiscal("C", 3, 0), fiscal("E", 1)]
        obs[-1]["data"].update(dates=[], fiscal_periods=[], values={})
        saved = deepcopy(obs)
        args = dict(spec=gp_definition(), roster=pool("ABCDE"), cal=calendar(sessions=[]))
        result = calculate(obs, **args)
        self.assertEqual(result, calculate(list(reversed(obs)), **args))
        self.assertEqual(saved, obs)
        self.assertEqual([v["reason"] for v in result["details"].values()],
                         [None, "rule_null", "zero_denominator", "data_unavailable", "insufficient_window"])
        self.assertEqual(result["batch"]["rows"][0]["score"], "0.000000")

    def test_F03_08_ok(self):
        first, second = batch(), other()
        reports = [review_handoff(b, as_of=LATE) for b in [first, second]]
        result = f.reuse_report(first, second, reviews=reports, framework_gaps=[])
        self.assertTrue(result["reused"])
        self.assertEqual(result["results"][1]["basis"], "fiscal")
        self.assertEqual(result["results"][1]["checks"]["incremental"]["status"], "unverified")

    def test_F03_08_error(self):
        a, b = batch(), other()
        reviews = [review_handoff(item, as_of=LATE) for item in (a, b)]
        report = f.reuse_report(a, b, reviews=reviews, framework_gaps=["requires new reader"])
        self.assertFalse(report["reused"])
        self.assertEqual(report["framework_gaps"], ["requires new reader"])
        with self.assertRaises(ValueError):
            f.reuse_report(a, b, reviews=reviews[::-1], framework_gaps=[])

    def test_F03_08_acceptance(self):
        a = batch()
        dates = ["2024-10-31", "2024-11-29", "2024-12-31"]
        b = calculate([record("A", dict(basis="full", currency="USD", dates=dates,
                                        values={"p": [100, 95, 120]}))],
                      spec=definition(formula="momentum", window=3, variables={"closeadj": "p"},
                                      name="M", factor_id="monthly"),
                      cal=calendar(sessions=dates), batch_id="month")["batch"]
        for item, expected in ((a, "1.000000"), (b, "0.200000")):
            rows = f.read_scores(item, at=T, expected_sha256=item["sha256"])
            self.assertEqual(rows[0]["score"], expected)
        proof = record("incremental", dict(batch_digest=b["sha256"], status="fail", reason="no increment"))
        reviews = [review_handoff(a, as_of=T), review_handoff(b, as_of=T, evidence=[proof])]
        result = f.reuse_report(a, b, reviews=reviews, framework_gaps=[])
        self.assertEqual(result["results"][1]["checks"]["incremental"]["status"], "fail")
        self.assertEqual(result["results"][0]["checks"]["incremental"]["status"], "unverified")

    def test_duplicate_visible_revision_identity_and_replay(self):
        with self.assertRaises(ValueError):
            f.historical_pool(scope(), [listing("A"), listing("B", symbol="SA")], as_of=T)
        with self.assertRaises(ValueError):
            f.historical_pool(scope(), [listing("A")]*2, as_of=T)
        with self.assertRaises(ValueError):
            f.historical_pool(scope(), [listing("A")], as_of=T, replay=True)
        with self.assertRaisesRegex(ValueError, "duplicate"):
            calculate([price("A", 102)]*2)
        with self.assertRaises(ValueError):
            calculate([price("A", 90, verified=False)])

    def test_unusable_correction_blocks_fallback_and_naive_times(self):
        result = calculate([price("A", 120), price("A", 122, revision=2, usable=False)])
        self.assertEqual(result["details"]["A"]["detail"], ["unusable_data"])
        for invalid in (price("A", 100, available_at="2025-01-06T13:30:00"),
                        price("A", True), price("A", "NaN"), price("A", -1)):
            with self.assertRaises(ValueError):
                calculate([invalid])

    def test_short_reversal_constant_and_context(self):
        with localcontext() as ctx:
            ctx.prec = 3
            a = calculate([price("A", "109.1234567")], spec=definition(direction="lower"))
        self.assertEqual(a["batch"]["rows"][0]["score"], "-9.123457")
        b = calculate([price("A", 100)], cleaning=dict(CLEAN, standardize=True))
        self.assertEqual(b["details"]["A"]["reason"], "constant_cross_section")

    def test_natr_warmup_seed_continuity_and_risk_only(self):
        dates = ["2024-12-30", "2024-12-31", "2025-01-02", "2025-01-03", "2025-01-06"]
        spec = definition(name="vol", formula="natr", seed_date=dates[0], window=3, direction="risk",
                          variables=dict(high="h", low="l", close="c"))
        def run(axis):
            data = dict(dates=axis, currency="USD", basis="split",
                        values=dict(h=[11]*len(axis), l=[9]*len(axis), c=[10]*len(axis)))
            return calculate([record("A", data)], spec=spec,
                             cal=calendar(sessions=axis, observation_date=axis[-1]))
        self.assertEqual(run(dates[:3])["details"]["A"]["reason"], "insufficient_window")
        result = run(dates)
        self.assertEqual(Decimal(result["details"]["A"]["raw_value"]), 20)
        self.assertEqual(result["batch"]["rows"][0]["missing_reason"], "risk_only")
        with self.assertRaises(ValueError):
            f.read_scores(result["batch"], at=T, expected_sha256=result["batch"]["sha256"])
        with self.assertRaisesRegex(ValueError, "seed"):
            run(dates[1:])
        with self.assertRaises(ValueError):
            f.freeze_factor(dict(spec, formula_version="PROJECT_STATE_SEED20180102_DAILY_v1"))

    def test_monthly_window_and_fiscal_gaps(self):
        with self.assertRaisesRegex(ValueError, "prior month"):
            calculate([], spec=definition(formula="momentum", variables={"closeadj": "p"}, window=2),
                      cal=calendar(sessions=["2024-12-31", "2025-01-03"]))
        row = fiscal("A", 0)
        row["data"].update(fiscal_periods=["2024-Q1", "2024-Q2", "2024-Q3", "2024-Q4"],
                           dates=["2024-03-31", "2024-06-30", "2024-09-30", "2024-12-31"],
                           values={"gp": [1, 2, 3, 4], "at": [None, None, None, 100]})
        args = dict(cal=calendar(sessions=[]), spec=gp_definition(window=4))
        self.assertEqual(calculate([row], **args)["batch"]["rows"][0]["score"], "0.100000")
        row["data"]["fiscal_periods"][1] = "2024-Q1"
        with self.assertRaises(ValueError):
            calculate([row], **args)

    def test_manifest_normalizes_direction_once_and_preserves_roster(self):
        p = f.historical_pool(scope("ABC"), [listing("A"), listing("B"), listing("C", market="XNYS")], as_of=T)
        b = calculate([price("A", 105)], spec=definition(direction="lower"), roster=p)["batch"]
        opts = dict(period_id="day6", published_at=T, received_at=T, expected_sha256=b["sha256"])
        manifest = f.score_manifest(b, excluded_symbols={"C": "SC"}, **opts)
        self.assertEqual(manifest["direction"], "higher")
        self.assertEqual(manifest["valid_score_count"], 1)
        self.assertEqual(manifest["rows"][0]["score"], "-5.000000")
        self.assertEqual([r["missing_reason"] for r in manifest["rows"]], [None, "data_unavailable", "market_mismatch"])
        self.assertEqual(len(b["rows"]), 2)
        with self.assertRaises(ValueError):
            f.score_manifest(b, excluded_symbols={}, **opts)
        with self.assertRaises(ValueError):
            f.score_manifest(b, excluded_symbols={"C": "SC"}, **dict(opts, received_at=LATE))

    def test_data_version_market_close_and_future_field(self):
        with self.assertRaisesRegex(ValueError, "version"):
            calculate([price("A", 100, data_version="other")])
        with self.assertRaisesRegex(ValueError, "closed"):
            calculate([], cal=calendar(close_at=t(6, "21:07:00")))
        with self.assertRaisesRegex(ValueError, "before close"):
            calculate([price("A", 100, published_at=t(6, "20:00:00"))])
        with self.assertRaises(ValueError):
            f.freeze_factor(definition(variables={"close": "forward_return"}))

    def test_catalog_does_not_execute_documented_expressions_or_relabel_frozen_ids(self):
        generic = definition(formula="documented", expression="median(px)", basis="split",
                             unit="USD", min_inputs=3, window=3)
        self.assertEqual(f.freeze_factor(generic)["expression"], "median(px)")
        with self.assertRaisesRegex(ValueError, "registration only"):
            calculate([], spec=generic)
        for changes in (dict(factor_id="TALIB::ROC", window=1), dict(factor_id="TALIB::NATR"),
                        dict(formula_version="RESEARCH_SEED20140102_DAILY_v1")):
            with self.assertRaises(ValueError):
                f.freeze_factor(definition(**changes))

    def test_delivery_before_inputs_and_legitimate_empty(self):
        b = batch()
        with self.assertRaisesRegex(ValueError, "delivery clocks"):
            f.score_manifest(b, expected_sha256=b["sha256"], period_id="d", published_at=BEFORE,
                             received_at=T, excluded_symbols={})
        b = calculate([], roster=pool([]))["batch"]
        wire = f.score_manifest(b, expected_sha256=b["sha256"], period_id="d", published_at=T,
                                received_at=T, excluded_symbols={})
        self.assertEqual((wire["batch_status"], wire["rows"]), ("COMPLETE_EMPTY", []))

    def test_manifest_nonempty_all_missing_is_no_scores(self):
        b = calculate([price("A", None)], roster=pool("AB"))["batch"]
        wire = f.score_manifest(b, expected_sha256=b["sha256"], period_id="d", published_at=T,
                                received_at=T, excluded_symbols={})
        self.assertEqual((wire["batch_status"], wire["valid_score_count"]), ("NO_SCORES", 0))
        self.assertTrue(wire["complete_batch"])
        self.assertEqual([(r["instrument_id"], r["score"], r["missing_reason"]) for r in wire["rows"]],
                         [("A", None, "missing_value"), ("B", None, "data_unavailable")])

    def test_manifest_all_excluded_rows_are_not_an_empty_list(self):
        p = f.historical_pool(scope("A"), [listing("A", listing_status="delisted")], as_of=T)
        b = calculate([], roster=p)["batch"]
        wire = f.score_manifest(b, expected_sha256=b["sha256"], period_id="d", published_at=T,
                                received_at=T, excluded_symbols={"A": "SA"})
        self.assertEqual((wire["batch_status"], wire["valid_score_count"]), ("NO_SCORES", 0))
        self.assertEqual(wire["rows"][0]["missing_reason"], "delisted")

    def test_manifest_valid_zero_counts_as_a_score(self):
        b = calculate([price("A", 100)], roster=pool("AB"))["batch"]
        wire = f.score_manifest(b, expected_sha256=b["sha256"], period_id="d", published_at=T,
                                received_at=T, excluded_symbols={})
        self.assertEqual((wire["batch_status"], wire["valid_score_count"]), ("COMPLETE_NONEMPTY", 1))
        self.assertEqual(wire["rows"][0]["score"], "0.000000")

    def test_14_tr_seed_wilder_update_and_missing_prefix(self):
        dates = ["2018-01-" + d for d in "02 03 04 05 08 09 10 11 12 16 17 18 19 22 23 24".split()]
        spec = definition(factor_id="TALIB::NATR", formula="natr", window=14, direction="risk",
                          formula_version="PROJECT_STATE_SEED20180102_DAILY_v1", seed_date=dates[0],
                          variables=dict(high="h", low="l", close="c"))
        data = dict(dates=dates, currency="USD", basis="split",
                    values=dict(h=[11]*15+[25], l=[9]*16, c=[10]*16))
        args = dict(spec=spec, cal=calendar(sessions=dates, observation_date=dates[-1]))
        self.assertEqual(Decimal(calculate([record("A", data)], **args)["details"]["A"]["raw_value"]), 30)
        data["values"]["c"][3] = None
        self.assertEqual(calculate([record("A", data)], **args)["details"]["A"]["reason"], "missing_value")

    def test_replay_requires_processed_evidence_before_signal(self):
        clocks = dict(received_at=BEFORE, processed_at=BEFORE)
        p = f.historical_pool(scope("A", **clocks), [listing("A", **clocks)], as_of=T, replay=True)
        late = price("A", 110, received_at=T, processed_at=LATE)
        self.assertEqual(calculate([late], roster=p)["details"]["A"]["reason"], "data_unavailable")
        with self.assertRaisesRegex(ValueError, "clocks"):
            calculate([dict(late, received_at=BEFORE, processed_at=T)], roster=p)
