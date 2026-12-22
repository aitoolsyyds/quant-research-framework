"""Rebuild ROC directly from the unpartitioned vendor file, including absences."""
import csv
import gzip
from pathlib import Path
import numpy as np
import pyarrow as pa
import pyarrow.compute as pc
import pyarrow.parquet as pq
import 计划 as plan
from daily_scope import check, pinned
from quote_audit import OUT as QUOTES
from roc_history import OUT
from roc_trial import commit


def verify():
    plan.verify_plan_files()
    report = plan.load(OUT/"汇总.json")
    binding = plan.load(OUT/"输入.json")
    src = plan.load(plan.PLAN / "公共输入候选索引.json")
    prices = plan.load(Path(src["price"]["path"]))
    pins = plan.load(QUOTES/"输入摘要.json")
    check(binding["prices"] == plan.digest(QUOTES/"行情核对.json") and
          plan.digest(QUOTES/"输入摘要.json") == plan.load(QUOTES/"行情核对.json")["input_sha256"], "price audit")
    raw = Path(prices["source"]["path"])
    check(plan.digest(raw) == pins[str(raw)], raw)
    master = list(plan.read_csv(pinned(prices["source_master"])))
    symbol = pa.array([r["ticker"] for r in master])
    col = {r["security_id"]:i for i,r in enumerate(master)}
    check(len(col) == len(master) == len(set(symbol.to_pylist())), "master")
    with gzip.open(pinned(prices["calendar"]), "rt") as stream:
        days = [r["session_date"] for r in csv.DictReader(stream)]
    days = days[days.index("2015-01-02")-10:days.index("2025-12-31")+1]
    positions = {d:i for i,d in enumerate(days)}
    day_array = pa.array(days)
    lookup = np.full((len(days), len(master)), -1, dtype=np.int32)
    original = pq.ParquetFile(raw)
    close = np.empty(original.metadata.num_rows, dtype=np.float64)
    offset = 0
    for b in original.iter_batches(columns=["date","ticker","close"], batch_size=262144):
        d = pc.fill_null(pc.index_in(b.column(0), value_set=day_array), -1).to_numpy()
        s = pc.fill_null(pc.index_in(b.column(1), value_set=symbol), -1).to_numpy()
        good = (d>=0) & (s>=0)
        lookup[d[good],s[good]] = offset + np.flatnonzero(good)
        close[offset:offset+len(b)] = pc.cast(b.column(2), pa.float64()).to_numpy()
        offset += len(b)
    print("raw source read", offset, flush=True)
    delta = 0
    valid = missing = 0
    seen = set()
    for record in report["months"]:
        month = record["batch"][:7]
        check(month not in seen and record["binding"] == plan.digest(OUT/"输入.json"), month)
        seen.add(month)
        keys = pq.read_table(pinned(binding["keys"][month]))
        t = pq.read_table(pinned(record))
        check(t.select(keys.column_names).equals(keys), month)
        d = np.array([positions[v] for v in t["observation_date"].to_pylist()])
        s = np.array([col[v] for v in t["security_id"].to_pylist()])
        left, right = lookup[d-10,s], lookup[d,s]
        for side, idx in (("lag",left), ("current",right)):
            check(np.array_equal(t[side+"_source_row_id"].fill_null(-1).to_numpy(),idx), month)
            present = idx >= 0
            check(np.array_equal(t[side+"_close"].to_numpy()[present],close[idx[present]]), month)
        ok = (left>=0) & (right>=0)
        values = t["modeled_roc_pct"].to_numpy()
        check(np.array_equal(ok, np.isfinite(values)) and t["modeled_roc_pct"].null_count == (~ok).sum(),month)
        check(np.array_equal(t["numerical_status"].to_numpy(),np.where(ok,"VALID","MISSING_REQUIRED_ENDPOINT")),month)
        check(pc.all(pc.equal(t["release_state"],"HELD_CLOCK")).as_py(), month)
        a,b = close[left[ok]],close[right[ok]]
        expected = (b-a)*100/a
        check(np.allclose(values[ok], expected, rtol=1e-12, atol=1e-10),month)
        delta = max(delta, float(np.max(np.abs(values[ok]-expected))))
        valid += int(ok.sum())
        missing += int((~ok).sum())
    check(seen == set(binding["keys"]) and len(seen) == 132 and
          report["counts"] == dict(VALID=valid,MISSING_REQUIRED_ENDPOINT=missing),"coverage")
    result = dict(valid=valid,missing=missing,months=len(seen),max_abs_pct_points=delta,
                  summary_sha256=plan.digest(OUT/"汇总.json"), verifier=plan.digest(Path(__file__)),
                  strict_known_at_proven=False, raw_rows=offset)
    commit(OUT/"全期原始行情核对.json", result)
    print(result)


if __name__ == "__main__":
    plan.require_external_output(OUT)
    with plan.external_output_lock(OUT/"run.lock"):
        verify()

