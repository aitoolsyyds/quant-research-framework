"""Identify the three strict STD differences using only sealed rows and the frozen operator semantics."""
from csv import DictReader
from gzip import open as gzopen
import importlib.metadata
import json
import math
from pathlib import Path
from statistics import stdev
from struct import pack, unpack
import sys

import pandas as pd
from pyarrow.parquet import ParquetFile

from receive import input_boundary, safe_terminal, p, OUT, STRUCTURE


def diagnose():
    safe_terminal()
    input_boundary()
    structure = p.prior.read(STRUCTURE)
    assert structure["status"] == "PASS_FROZEN_STRUCTURAL_READBACK" and structure["native"] == p.NATIVE
    miss_path = OUT/"arithmetic/ROLLING_VERIFICATION.json"
    reported = p.prior.read(miss_path)
    assert reported["count"] == 3024 and reported["mismatch_count"] == 3
    mismatched_dates = {day for row in reported["mismatches"] for day, factor in (row["key"],) if factor == "QLIB::STD"}
    assert len(mismatched_dates) == 3
    manifest = p.prior.read(p.RUN/"PREFLIGHT.json")
    rb = p.prior.read(p.RUN/"READBACK.json")
    source = Path(rb["source_frame"]["path"])
    assert source.is_relative_to(p.RUN) and p.prior.pin(source) == rb["source_frame"]
    calendar = Path(manifest["calendar"]["path"])
    assert p.prior.pin(calendar) == manifest["calendar"]
    with gzopen(calendar,"rt",newline="") as stream:
        schedule = [row["session_date"] for row in DictReader(stream)]
    index = {day:i for i,day in enumerate(schedule)}
    assert len(index) == len(schedule)
    rows = ParquetFile(source).read(columns=["native_security_id","date","close"]).to_pylist()
    assert all(row["native_security_id"] == p.NATIVE for row in rows)
    market = {row["date"].isoformat():row["close"] for row in rows}
    assert len(market) == len(rows)
    stored = {}
    for ref in structure["table_hashes"]:
        path = Path(ref["path"])
        if path.name != "facts.parquet":
            continue
        assert path.is_relative_to(p.RUN) and p.prior.pin(path) == ref
        for fact in ParquetFile(path).read(columns=["period_id","security_id","source_id","status","raw_tag","raw_bits"]).to_pylist():
            if fact["source_id"] == "QLIB::STD":
                day = fact["period_id"]
                assert day not in stored and fact["security_id"] == f"SHARADAR:{p.NATIVE}"
                assert fact["status"] == "FINITE" and fact["raw_tag"] == 2
                stored[day], = unpack(">d",pack(">Q",fact["raw_bits"]))
    days = manifest["target_days"]
    assert set(stored) == set(days) and len(stored) == 252
    tolerance = p.prior.read(p.RUN/"EXPECTED_READY.json")["tolerance"]
    assert tolerance == dict(abs=1e-12,rel=1e-12)
    match = dict(abs_tol=tolerance["abs"],rel_tol=tolerance["rel"])
    observed, exact_endpoint, within_endpoint, strict_dates, detail = [], 0, 0, set(), []
    for day in days:
        end = index[day]
        endpoint_days = schedule[end-199:end+1]
        assert len(endpoint_days) == 200
        values = [market.get(d) for d in endpoint_days]
        literal = stdev(values[-5:])/values[-1]
        series = pd.Series(values,dtype="float64")
        rolled_endpoint = float(series.rolling(5,min_periods=1).std(ddof=1).iloc[-1]/values[-1])
        coded = stored[day]
        exact_endpoint += pack(">d",coded) == pack(">d",rolled_endpoint)
        within_endpoint += math.isclose(coded,rolled_endpoint,**match)
        observed.append(abs(coded-rolled_endpoint))
        if not math.isclose(coded,literal,**match):
            strict_dates.add(day)
            only_five = pd.Series(values[-5:],dtype="float64")
            fresh_rolling = float(only_five.rolling(5,min_periods=1).std(ddof=1).iloc[-1]/values[-1])
            detail.append(dict(date=day,close_dates=endpoint_days[-5:],five_closes=values[-5:],
                               distinct_float_values=len({n.hex() for n in values[-5:]}),
                               literal_five_day=literal,standalone_pandas_five_day=fresh_rolling,
                               rolling_from_frozen_200_day_endpoint=rolled_endpoint,
                               produced=coded,absolute_difference=abs(coded-literal)))
    assert strict_dates == mismatched_dates and len(detail) == 3
    assert all(r["distinct_float_values"] == 1 and r["literal_five_day"] == r["standalone_pandas_five_day"] == 0.0
               and r["rolling_from_frozen_200_day_endpoint"] == r["produced"] for r in detail)
    locked_math = p.prior.FACTOR/"研究推进_2026-12-01/阶段6并行演算_2026-12-01_v1/C_技术265六日固定参考边界修复_v127/calibrate.py"
    endpoint_dispatch = p.prior.PIPE/"technical_adapter/price_production/batch.py"
    qlib_ops = Path(sys.prefix)/"lib/python3.12/site-packages/qlib/data/ops.py"
    assert "positions[period_days[0]]-199" in locked_math.read_text()
    assert "for day in selected:" in endpoint_dispatch.read_text()
    assert 'super(Std, self).__init__(feature, N, "std")' in qlib_ops.read_text()
    assert "series.rolling(self.N, min_periods=1)" in qlib_ops.read_text()
    result = dict(status="STRICT_DIFFERENCES_REPRODUCED_BY_FROZEN_PATH",native=p.NATIVE,formula="Std($close, 5)/$close",
                  mathematical_mismatches=detail,count_std_dates=252,bit_exact_200_session_operator_replays=exact_endpoint,
                  within_tolerance_200_session_operator_replays=within_endpoint,
                  max_abs_difference_against_running_operator=max(observed),pandas=pd.__version__,
                  qlib_distribution=importlib.metadata.version("pyqlib"),tolerance=tolerance,
                  proof_sources=[p.prior.pin(f) for f in (locked_math,endpoint_dispatch,qlib_ops)],
                  source=rb["source_frame"],calendar=manifest["calendar"],strict_receipt=p.prior.pin(miss_path),
                  production_invocations=0,lock_attempts=0,ledger_writes=0,
                  meaning="The rolling implementation carries floating-point state across the 200-session endpoint prefix. The last five sealed closes are exactly equal. The strict independent arithmetic finding remains open.",
                  command=list(sys.orig_argv))
    dest = OUT/"STD_DIAGNOSTIC.json"
    p.prior.write(dest,result)
    return dict(receipt=p.prior.pin(dest),endpoint_exact=exact_endpoint,endpoint_within_tolerance=within_endpoint,strict_mismatches=len(detail))


if __name__ == "__main__":
    print(json.dumps(diagnose(),ensure_ascii=False))
