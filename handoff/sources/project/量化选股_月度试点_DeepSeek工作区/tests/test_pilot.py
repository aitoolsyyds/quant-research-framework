"""Independent hand checks and a closed synthetic end-to-end trial."""

import csv
from datetime import date, datetime, time, timedelta
import json
from pathlib import Path
import subprocess
import sys
import tempfile
import unittest

from quant_pilot import pilot_core as core
from quant_pilot.io_contract import FILES, NY, ids_sha, sha_file
from quant_pilot.pipeline import METHOD, evaluate, parse_config, run_rank, write_json, write_rows


def open_close(d):
    return datetime.combine(d, time(9, 30), NY), datetime.combine(d, time(16), NY)


def bar(d, close, turnover=1000):
    return {"split_close": close, "split_high": close + 1, "split_low": close - 1, "return_index": close,
            "dollar_volume": turnover, "status": "VALID", "available_at": open_close(d)[1]}


def report(end, ready, *, dim="ARY", year=2019, quarter=0, gross=30.0, ocf=20.0):
    return {"dimension": dim, "period_end": end, "fiscal_year": year, "fiscal_quarter": quarter,
            "available_at": open_close(ready)[1], "status": "VALID", "assets": 100.0, "gross_profit": gross,
            "revenue": 70.0, "cost": 60.0, "ocf": ocf}


def read_table(path):
    with path.open(newline="", encoding="utf-8") as stream:
        return list(csv.DictReader(stream))


class MathTests(unittest.TestCase):
    def test_momentum_and_high52_use_months_and_distinct_price_fields(self):
        days = [date(2020, m, 28) for m in range(1, 13)] + [date(2021, 1, 29)]
        rows = {d: bar(d, 50 + i) for i, d in enumerate(days)}
        rows[days[0]]["return_index"] = 100.0
        rows[days[-2]].update(return_index=130.0, split_close=100.0)
        rows[days[-1]].update(return_index=999.0, split_close=80.0)
        cutoff = open_close(days[-1])[1] + timedelta(hours=4)
        self.assertAlmostEqual(core.momentum(rows, days, days[-1], cutoff).raw, 0.3)
        self.assertAlmostEqual(core.high52(rows, days, days[-1], cutoff).raw, 0.8)
        rows[days[3]]["available_at"] = cutoff + timedelta(seconds=1)
        self.assertEqual(core.momentum(rows, days, days[-1], cutoff).state, core.HELD)
        self.assertEqual(core.high52(rows, days, days[-1], cutoff).state, core.HELD)

    def test_wilder_seed_and_recurrence(self):
        days = [date(2018, 1, 2) + timedelta(days=i) for i in range(16)]
        closes = [100 + i for i in range(15)] + [111]
        rows = {d: bar(d, price) for d, price in zip(days, closes, strict=True)}
        rsi, natr = core.technical(rows, days, days[-1], open_close(days[-1])[1], days[0])
        self.assertAlmostEqual(rsi.raw, 100 * 13 / 16)
        self.assertAlmostEqual(natr.raw, 100 * (13 * 2 + 4) / 14 / 111)
        flat = {d: bar(d, 100) for d in days}
        self.assertEqual(core.technical(flat, days, days[-1], open_close(days[-1])[1], days[0])[0].raw, 50)
        del rows[days[5]]
        self.assertTrue(all(v.state == core.HELD for v in core.technical(
            rows, days, days[-1], open_close(days[-1])[1], days[0])))

    def test_finance_uses_discrete_quarters_and_point_in_time(self):
        d = date(2021, 1, 29)
        cutoff = open_close(d)[1]
        annual = report(date(2019, 12, 31), date(2020, 2, 15), ocf=15)
        quarters = []
        for i, (end, year, q) in enumerate([(date(2019, 12, 31), 2019, 4), (date(2020, 3, 31), 2020, 1),
                                            (date(2020, 6, 30), 2020, 2), (date(2020, 9, 30), 2020, 3)]):
            quarters.append(report(end, end + timedelta(days=20), dim="ARQ", year=year, quarter=q,
                                   gross=999, ocf=1 + i))
        late = {**quarters[-1], "available_at": cutoff + timedelta(seconds=1), "ocf": 999}
        gross, ocf = core.financial([annual, *quarters, late], d, cutoff)
        self.assertAlmostEqual(gross.raw, 0.4)
        self.assertAlmostEqual(ocf.raw, 0.1)
        gross, ocf = core.financial([annual], d, cutoff)
        self.assertAlmostEqual(gross.raw, 0.3)
        self.assertAlmostEqual(ocf.raw, 0.15)
        self.assertTrue(all(v.state == core.HELD for v in core.financial([annual, *quarters[1:]], d, cutoff)))

    def test_percentiles_ties_and_cohort(self):
        raw = {k: core.Value(2.0, core.FINITE, "OK") for k in core.SCORED_KEYS}
        incomplete = {**raw, "high52": core.Value(None, core.NULL, "MISSING")}
        weights = dict.fromkeys(core.SCORED_KEYS, 0.25)
        result = core.score_features({"A": raw, "B": raw, "C": incomplete}, weights)
        self.assertEqual(core.percentile({"X": 1.0, "A": 3.0, "B": 3.0}), {"X": 0.0, "A": 75.0, "B": 75.0})
        self.assertEqual([(result[s]["score"], result[s]["rank"]) for s in "ABC"], [(50, 1), (50, 2), (None, None)])


class ClosedTrial(unittest.TestCase):
    def setUp(self):
        tmp = tempfile.TemporaryDirectory(prefix="monthly-pilot-synthetic-")
        self.addCleanup(tmp.cleanup)
        self.root = Path(tmp.name)
        self.inputs = self.root / "input"
        self.inputs.mkdir()
        self.out = self.root / "runs"
        self.asof = date(2021, 1, 29)
        first = date(2018, 1, 2)
        days = (first + timedelta(days=i) for i in range((date(2021, 3, 4) - first).days + 1))
        self.days = [d for d in days if d.weekday() < 5]
        self.suffix = {"X1": 1, "X2": 2, "X3": 3}
        cutoff = open_close(self.asof)[1]
        write_rows(self.inputs / "calendar.csv", FILES["calendar.csv"],
                   ((d, *open_close(d)) for d in self.days))
        write_rows(self.inputs / "universe.csv", FILES["universe.csv"],
                   ((self.asof, s, first, 1, cutoff) for s in self.suffix))
        write_rows(self.inputs / "market.csv", FILES["market.csv"],
                   ((s, d, open_close(d)[1], "VALID", close, close + 1, close - 1, close, k * 1000)
                    for s, k in self.suffix.items() for i, d in enumerate(self.days) if d <= self.asof
                    for close in [100 + i * k / 100]))
        write_rows(self.inputs / "fundamentals.csv", FILES["fundamentals.csv"],
                   ((s, "ARY", "2019-12-31", 2019, 0, "2020-02-14T16:00:00-05:00", "VALID",
                     100, k * 10, 100, 100 - k * 10, k * 20) for s, k in self.suffix.items()))
        start = self.days.index(self.asof) + 1
        self.entry, self.exit = self.days[start], self.days[start + 20]
        self.write_outcomes()
        self.config_path = Path(__file__).resolve().parents[1] / "config.json"
        self.config = parse_config(self.config_path)
        self.config.update(end_month="2021-01", pool_size=3)
        self.manifest = {
            "schema": "quant-monthly-pilot-input-v1", "market": "NASDAQ_COMMON_USD",
            "snapshot_id": "artificial-only", "source": "generated fixture",
            "usage_evidence": "artificial data", "eligibility_evidence": "fixture census",
            "calendar_evidence": "artificial weekday schedule", "calendar_complete": True,
            "market_return_index": "SPLIT_AND_CASH_DISTRIBUTION_ADJUSTED_PRICE_INDEX",
            "fundamentals_basis": "ARY_ANNUAL_ARQ_DISCRETE_SAME_CURRENCY_AS_FILED",
            "eligible_universe": {self.asof.isoformat(): {"rows": 3, "ids_sha256": ids_sha(self.suffix),
                                                        "complete": True}},
        }
        self.rehash()

    def write_outcomes(self, missed=None):
        write_rows(self.inputs / "outcomes.csv", FILES["outcomes.csv"],
                   ((self.asof, s, self.entry, self.exit, open_close(self.exit)[1], "VALID",
                     METHOD, k / 10) for s, k in self.suffix.items() if s != missed))

    def rehash(self):
        self.manifest["files"] = {name: sha_file(self.inputs / name) for name in FILES
                                  if (self.inputs / name).is_file()}
        write_json(self.inputs / "manifest.json", self.manifest)

    def test_plan_default_and_cli_requires_explicit_compute(self):
        cwd = self.config_path.parent
        result = subprocess.run([sys.executable, "-m", "quant_pilot"], cwd=cwd, capture_output=True, text=True, check=True)
        self.assertEqual(json.loads(result.stdout)["formal_compute"], "PAUSED")
        result = subprocess.run([sys.executable, "-m", "quant_pilot", "run", "--input", str(self.inputs),
                                 "--output", str(self.out), "--run-id", "must-not-run"], cwd=cwd,
                                capture_output=True, text=True)
        self.assertEqual(result.returncode, 2)
        self.assertFalse(self.out.exists())

    def test_raw_only_emits_all_six_values_without_ranks(self):
        raw = run_rank(self.inputs, self.out, "values-only", self.config, raw_only=True)
        self.assertEqual(read_table(raw / "months.csv")[0]["state"], "RAW_ONLY")
        self.assertEqual(len(read_table(raw / "raw_factors.csv")), 18)
        self.assertFalse((raw / "ranks.csv").exists())
        self.assertEqual(json.loads((raw / "receipt.json").read_text())["mode"], "raw")

    def test_rank_repeatability_and_forward_evaluation(self):
        self.manifest["files"].pop("outcomes.csv")
        write_json(self.inputs / "manifest.json", self.manifest)
        rank = run_rank(self.inputs, self.out, "rank1", self.config)
        second = run_rank(self.inputs, self.out, "rank2", self.config)
        for f in ("months.csv", "raw_factors.csv", "ranks.csv"):
            self.assertEqual(sha_file(rank / f), sha_file(second / f))
        self.assertEqual(len(read_table(rank / "raw_factors.csv")), 18)
        self.assertEqual({r["security_id"]: r["rank"] for r in read_table(rank / "ranks.csv")},
                         {"X1": "3", "X2": "2", "X3": "1"})
        self.rehash()
        res = evaluate(self.inputs, rank, self.out, "eval1")
        labels = read_table(res / "evaluation.csv")
        self.assertEqual([r["fee_bps"] for r in labels], ["0", "20", "50"])
        self.assertAlmostEqual(float(labels[0]["top20_net"]), .3)
        self.assertAlmostEqual(float(labels[0]["momentum_top20_net"]), .3)
        self.assertAlmostEqual(float(labels[0]["same_cohort_net"]), .2)
        self.assertAlmostEqual(float(labels[0]["spearman_ic"]), 1.0)
        digest = sha_file(rank / "ranks.csv")
        with self.assertRaisesRegex(ValueError, "run already exists"):
            run_rank(self.inputs, self.out, "rank1", self.config)
        self.assertEqual(sha_file(rank / "ranks.csv"), digest)
        self.write_outcomes(missed="X1")
        self.rehash()
        res = evaluate(self.inputs, rank, self.out, "eval-missing")
        self.assertEqual(read_table(res / "evaluation.csv")[0]["reason"], "UNVERIFIED_COHORT_OUTCOME")

    def test_corruption_and_unknown_liquidity_are_distinct(self):
        name = self.inputs / "market.csv"
        rows = read_table(name)
        last = next(row for row in rows if row["session"] == self.asof.isoformat() and row["security_id"] == "X1")
        last["available_at"] = "2021-01-29T20:01:00-05:00"
        fields = FILES[name.name]
        write_rows(name, fields, ([row[key] for key in fields] for row in rows))
        with self.assertRaisesRegex(ValueError, "SHA-256 mismatch"):
            run_rank(self.inputs, self.out, "bad", self.config)
        self.assertFalse(self.out.exists())
        self.rehash()
        rank = run_rank(self.inputs, self.out, "held", self.config)
        month = read_table(rank / "months.csv")[0]
        self.assertEqual(month["reason"], "UNKNOWN_LIQUIDITY_1")
        self.assertEqual(read_table(rank / "ranks.csv"), [])


if __name__ == "__main__":
    unittest.main()
