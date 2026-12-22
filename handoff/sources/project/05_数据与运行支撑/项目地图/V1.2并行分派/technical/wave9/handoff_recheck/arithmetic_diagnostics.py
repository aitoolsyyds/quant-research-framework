"""Rehearse and precheck Wave 9's independent arithmetic without running production."""
from collections import Counter
from csv import DictReader
from datetime import date
from gzip import open as gzopen
from importlib.util import module_from_spec, spec_from_file_location
import json
import math
from pathlib import Path
import sys
from types import SimpleNamespace
from unittest.mock import patch

import pyarrow as pa
import pyarrow.parquet as pq

sys.path.insert(0, str(Path(__file__).resolve().parents[1]))
import prepare as p

OUT = Path(__file__).resolve().parent
FIELDS = ("open", "high", "low", "close", "volume")
FLAGS = tuple(f"{field}_{suffix}" for field in FIELDS for suffix in ("purpose_quality_ready", "domain_ready"))
COLUMNS = ("native_security_id", "date", *FIELDS, *FLAGS)


def load_methods():
    path = p.WAVE8/"independent_arithmetic.py"
    spec = spec_from_file_location("_existing_independent_arithmetic", path)
    existing = module_from_spec(spec)
    spec.loader.exec_module(existing)
    methods = existing.set_up()
    assert existing.scope(*methods) == p.prior.read(p.WORK/"INDEPENDENT_ARITHMETIC_PLAN.json")
    return methods


def calendar_and_dates():
    manifest = p.prior.read(p.RUN/"PREFLIGHT.json")
    ref = manifest["calendar"]
    cal = Path(ref["path"])
    assert p.prior.pin(cal) == ref
    with gzopen(cal, "rt", newline="") as stream:
        sessions = [r["session_date"] for r in DictReader(stream)]
    days = manifest["target_days"]
    assert sessions == sorted(set(sessions)) and len(days) == 252
    assert days == [d for d in sessions if d.startswith("2010-")]
    index = {day:i for i,day in enumerate(sessions)}
    needed = set()
    for day in days:
        i = index[day]
        assert i >= 59
        needed.update(sessions[i-4:i+1])
        needed.add(sessions[i-59])
    return cal, days, sorted(needed)


def source_diagnostics(rows, needed):
    by_date = {}
    issues = []

    def issue(kind, day):
        issues.append(dict(kind=kind, date=day))

    relevant = set(needed)
    for row in rows:
        day = row["date"].isoformat()
        if day not in relevant:
            continue
        if day in by_date:
            issue("duplicate_session", day)
            continue
        by_date[day] = row
        if row["native_security_id"] != p.NATIVE:
            issue("wrong_native", day)
        if any(row[flag] is not True for flag in FLAGS):
            issue("unready_field", day)
        values = [row[name] for name in FIELDS]
        if any(value is None or not math.isfinite(value) for value in values):
            issue("missing_or_nonfinite_value", day)
            continue
        o, h, low, c, volume = values
        if min(o,h,low,c) <= 0 or volume < 0:
            issue("invalid_price_or_volume", day)
        if not low <= min(o,c) <= max(o,c) <= h:
            issue("inconsistent_open_high_low_close", day)
    for day in sorted(relevant-set(by_date)):
        issue("missing_required_session", day)
    return dict(required_sessions=len(relevant), observed_required_sessions=len(by_date),
                issue_counts=dict(Counter(row["kind"] for row in issues)), first_issues=issues[:40])


def expected_ramp(index):
    o = 100.0 + index
    c = o + 2
    v = 1000.0 + 2 * index
    eps = 1e-12
    sd = math.sqrt(2.5)
    candle = dict(KMID=2/o, KLEN=8/o, KMID2=2/(8+eps), KUP=3/o, KUP2=3/(8+eps),
                  KLOW=3/o, KLOW2=3/(8+eps), KSFT=2/o, KSFT2=2/(8+eps))
    rolling = dict(MA=(c-2)/c, STD=sd/c, MAX=(o+5)/c, MIN=(o-7)/c, RSV=9/(12+eps),
                   VMA=(v-4)/(v+eps), VSTD=2*sd/(v+eps), OPEN=(o-59)/c,
                   HIGH=(o-54)/c, LOW=(o-62)/c, CLOSE=(o-57)/c, VOLUME=(v-118)/(v+eps))
    return candle, rolling


def selftest():
    candle, rolling = load_methods()
    cal, days, needed = calendar_and_dates()
    rows = [dict(native_security_id=p.NATIVE, date=date.fromisoformat(day), open=100.0+i,
                 high=105.0+i, low=97.0+i, close=102.0+i, volume=1000.0+2*i,
                 **dict.fromkeys(FLAGS,True)) for i,day in enumerate(needed)]
    by_date = {day:(i,row) for i,(day,row) in enumerate(zip(needed,rows,strict=True))}
    assert not source_diagnostics(rows,needed)["issue_counts"]
    table = pa.Table.from_pylist(rows)
    with patch.object(rolling.pq, "ParquetFile", return_value=SimpleNamespace(read=lambda columns:table.select(columns))):
        all_rolling = rolling.source_values(Path("<synthetic-source>"),days,cal)
    tolerance = p.prior.read(p.RUN/"EXPECTED_READY.json")["tolerance"]
    margins = dict(abs_tol=tolerance["abs"],rel_tol=tolerance["rel"])
    comparisons = 0
    worst = 0.0
    for day in days:
        i,row = by_date[day]
        expect_candle, expect_rolling = expected_ramp(i)
        against = [(candle.candle(row),expect_candle),({name:all_rolling[day,f"QLIB::{name}"] for name in expect_rolling},expect_rolling)]
        for actual,expected in against:
            assert actual.keys() == expected.keys()
            for name,answer in expected.items():
                assert math.isclose(actual[name],answer,**margins), (day,name,actual[name],answer)
                comparisons += 1
                worst = max(worst,abs(actual[name]-answer))

    a,*rest = rows
    def modified(**changes):
        return [a | changes,*rest]

    faults = dict(
        duplicate_session=[a,*rows], missing_required_session=rest,
        wrong_native=modified(native_security_id=p.NATIVE+1),
        unready_field=modified(open_domain_ready=False),
        missing_or_nonfinite_value=modified(high=math.inf),
        invalid_price_or_volume=modified(volume=-1.0),
        inconsistent_open_high_low_close=modified(high=a["low"]),
    )
    observed = {}
    for expected,bad_rows in faults.items():
        actual = source_diagnostics(bad_rows,needed)["issue_counts"]
        assert actual.get(expected) == 1, (expected,actual)
        observed[expected] = actual
    assert not source_diagnostics(modified(volume=0.0),needed)["issue_counts"]
    assert comparisons == 5292
    return dict(status="PASS_SYNTHETIC", native=p.NATIVE, candidate_real_comparisons=0, synthetic_comparisons=comparisons,
                synthetic_price_file_reads=0, target_dates=len(days), needed_sessions=len(needed), max_abs_difference=worst,
                frozen_tolerance=tolerance, anomaly_probes=observed, zero_volume_validated=True)


def inspect_sealed():
    manifest = p.prior.read(p.RUN/"PREFLIGHT.json")
    readback = p.prior.read(p.RUN/"READBACK.json")
    record = readback["record"]
    assert record["native"] == p.NATIVE and record["samples"] == 0
    assert record["keys"] == manifest["component_keys"] == 79632 and readback["structure_differences"] == 0
    root = p.RUN/"runs"/str(p.NATIVE)
    assert prior_pin(root/"READY.json") == record["ready"]
    source = root/str(p.NATIVE)/"source_frame/window.parquet"
    assert prior_pin(source) == readback["source_frame"]
    _, _, needed = calendar_and_dates()
    diagnostics = source_diagnostics(pq.ParquetFile(source).read(columns=COLUMNS).to_pylist(),needed)
    return dict(status="REVIEW_SOURCE_EXCEPTIONS_BEFORE_ARITHMETIC" if diagnostics["issue_counts"] else "SOURCE_READY_FOR_SUPPLEMENT",
                source=readback["source_frame"],candidate_real_comparisons=0,diagnostics=diagnostics)


def prior_pin(path):
    return p.prior.pin(path.resolve(strict=True))


if __name__ == "__main__":
    action, = sys.argv[1:]
    result = {"selftest":selftest, "verify-sealed-source":inspect_sealed}[action]()
    print(json.dumps(dict(result, argv=list(sys.orig_argv)),ensure_ascii=False))
    sys.exit(2 if result["status"] == "REVIEW_SOURCE_EXCEPTIONS_BEFORE_ARITHMETIC" else 0)
