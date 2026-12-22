"""Compare numeric MACD errors over four dates in the nine approved saved windows."""
import csv
from datetime import datetime, timezone
from decimal import Decimal, localcontext
import gzip
import json
import math
from pathlib import Path
import sys

import pyarrow as pa
import pyarrow.parquet as pq

from check import HERE, PREFIX, doc, ema, opened, require

DATES = ("2018-12-31", "2019-12-31", "2020-03-31", "2020-12-31")
PROJECT = next(p for p in HERE.parents if p.name == "量化研究")
SOURCES = PROJECT / ("因子研究与量化选股/研究推进_2026-12-01/阶段6并行演算_2026-12-01_v1/"
                             "A_复合时序与Hilbert组件_v5")
NAMES = ("MACD", "Signal", "Histogram")
PARAMETERS = {"optInFastPeriod": 12, "optInSlowPeriod": 26, "optInSignalPeriod": 9}


def reference(prices):
    with localcontext() as ctx:
        ctx.prec = 90
        values = [Decimal.from_float(v) for v in prices]
        fast = ema(values[14:], 12)
        slow = ema(values, 26)
        spreads = [a - b for a, b in zip(fast, slow, strict=True)]
        signal = ema(spreads, 9)[-1]
        return tuple(float(x) for x in (spreads[-1], signal, spreads[-1] - signal))


def floating(prices, anchor):
    def smooth(values, length):
        k = 2.0 / (length + 1)
        level = math.fsum(values[:length]) / length
        out = [level]
        for value in values[length:]:
            level = k * value + (1.0 - k) * level
            out.append(level)
        return out

    shifted = [v - anchor for v in prices]
    spreads = [a - b for a, b in zip(smooth(shifted[14:], 12), smooth(shifted, 26), strict=True)]
    signal = smooth(spreads, 9)[-1]
    return spreads[-1], signal, spreads[-1] - signal


def analyze():
    sys.path.insert(0, str(SOURCES))
    import stable_project

    supplemental = HERE / "nine-002/SUPPLEMENTAL_NINE_BUCKET_READBACK.json"
    intake, intake_pin = doc(supplemental)
    model = SOURCES / "stable_project.py"
    _, model_pin = opened(model)
    require(model_pin["sha256"] == "693d61e252daa7ae3da0cd1618b30bee539722677eeb6ad29bf44f9f2e00e164",
            "FROZEN_MACD_STABLE_IMPLEMENTATION_CHANGED")
    by_date = {date: {"eligible_securities": 0, "not_enough_valid_input": 0} for date in DATES}
    totals = {mode: {"comparisons": 0, "strict_outside": 0, "existing_fixture_outside": 0, "max_absolute": 0.0}
              for mode in ("registered", "last_anchor", "unshifted")}
    mismatches = {mode: [] for mode in totals}
    for label, review_ref in intake["bucket_runs"].items():
        review, _ = doc(Path(review_ref["path"]), review_ref)
        bucket = int(label)
        scope_ref = review["frozen_scope"]
        scope, _ = doc(Path(scope_ref["path"]), scope_ref)
        dates = scope["date_axis"]
        cal = dates["calendar_pin"]
        cal_bytes, _ = opened(Path(cal["path"]), cal)
        sessions = [item["session_date"] for item in csv.DictReader(gzip.decompress(cal_bytes).decode().splitlines())
                    if PREFIX <= item["session_date"] <= DATES[-1]]
        require(len(sessions) == 756 and set(DATES) <= set(sessions), "EXACT_FROZEN_FOUR_DATE_SCOPE_CHANGED")
        window = review["emitted_window"]
        raw, _ = opened(Path(window["path"]), window)
        rows = pq.read_table(pa.BufferReader(raw), columns=["native_security_id", "date", "close",
                                                               "field_issue_mask"]).to_pylist()
        bars = {}
        for row in rows:
            date = row["date"].isoformat()
            if PREFIX <= date <= DATES[-1]:
                timeline = bars.setdefault(row["native_security_id"], {})
                require(date not in timeline, "DUPLICATE_FROZEN_PRICE_COORDINATE")
                timeline[date] = row
        bucket_ref, = (r for r in scope["buckets"] if r["bucket"] == bucket)
        for member in bucket_ref["targets"]:
            native = member["native"]
            timeline = bars.get(native, {})
            for date in DATES:
                prefix = [timeline.get(day) for day in sessions[:sessions.index(date) + 1]]
                if not all(r and r["close"] is not None and r["close"] > 0 and math.isfinite(r["close"])
                           and r["field_issue_mask"] & 776 == 0 for r in prefix):
                    by_date[date]["not_enough_valid_input"] += 1
                    continue
                by_date[date]["eligible_securities"] += 1
                prices = [r["close"] for r in prefix]
                expected = reference(prices)
                outputs = {"registered": stable_project.endpoint("macd", prices, PARAMETERS),
                           "last_anchor": floating(prices, prices[-1]), "unshifted": floating(prices, 0.0)}
                for mode, numbers in outputs.items():
                    track = totals[mode]
                    for name, got, want in zip(NAMES, numbers, expected, strict=True):
                        delta = abs(got - want)
                        loose = 1e-12 + abs(want) * 1e-10
                        strict = 1e-12 + abs(want) * 1e-12
                        track["comparisons"] += 1
                        track["max_absolute"] = max(track["max_absolute"], delta)
                        if delta > loose:
                            track["existing_fixture_outside"] += 1
                        if delta > strict:
                            track["strict_outside"] += 1
                            mismatches[mode].append({"bucket": bucket, "native": native, "date": date,
                                                     "component": name, "absolute_error": delta})
    require(all(sum(counts.values()) == 310 for counts in by_date.values()), "FIXED_DATE_SECURITY_SCOPE_CHANGED")
    due = sum(r["eligible_securities"] for r in by_date.values()) * 3
    require(all(r["comparisons"] == due for r in totals.values()), "EXACT_THREE_COMPONENT_COMPARISONS_REQUIRED")
    return {"status": "MACD_PRECISION_OVER_FOUR_FROZEN_INPUT_DATES_CHECKED",
            "observed_at": datetime.now(timezone.utc).isoformat(), "by_date": by_date, "methods": totals,
            "strict_differences": mismatches, "saved_windows_are_frozen_research_inputs": True,
            "historical_daily_published_outputs_compared": False, "formula_modified": False,
            "formal_credit_delta": 0, "inputs": [intake_pin, model_pin]}


if __name__ == "__main__":
    print(json.dumps(analyze(), ensure_ascii=False, indent=2, allow_nan=False))
