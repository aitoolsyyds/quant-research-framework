"""Compare every modeled ROC key to the original text prices and calendar."""
from collections import Counter
import csv
from datetime import datetime, timedelta
from decimal import Decimal
import gzip
from pathlib import Path
import sys

import pyarrow.compute as pc
import pyarrow.parquet as pq

import 计划 as plan
from daily_scope import check


def verify(folder):
    path = folder / "试算输入.json"
    binding = plan.load(path)
    report = plan.load(folder / "试算回执.json")
    check(report["binding"] == plan.digest(path), "input hash")
    for file, digest in binding["inputs"].items():
        check(plan.digest(Path(file)) == digest, file)
    with gzip.open(binding["calendar"], "rt") as stream:
        closes = {r["session_date"]: datetime.fromisoformat(r["close"]) for r in csv.DictReader(stream)}
    axis = list(closes)
    keys = pq.read_table(binding["keys"]).to_pylist()
    required = {(k["security_id"], k["observation_date"]): k for k in keys}
    check(len(required) == len(keys), "duplicate candidate")
    days = sorted({d for _, d in required})
    lag = {d: axis[axis.index(d)-10] for d in days}
    next_close = {d: closes[axis[axis.index(d)+1]] for d in days + list(lag.values())}
    with open(binding["securities"], encoding="utf-8-sig") as f:
        symbols = {r["ticker"]: "SHARADAR:" + r["permaticker"] for r in csv.DictReader(f)}
    original = pq.ParquetFile(binding["source"])
    lookup = {}
    offset = 0
    for batch in original.iter_batches(columns=["date", "ticker", "close"], batch_size=131072):
        dates = batch.column(0)
        keep = pc.and_(pc.greater_equal(dates, lag[days[0]]), pc.less_equal(dates, days[-1]))
        for pos, (d, ticker, value) in zip(pc.indices_nonzero(keep).to_pylist(),
                zip(*[col.to_pylist() for col in batch.filter(keep).columns]), strict=True):
            if ticker in symbols:
                key = symbols[ticker], d
                check(key not in lookup, key)
                lookup[key] = offset + pos, ticker, Decimal(value)
        offset += batch.num_rows
    counts = Counter()
    err = Decimal(0)
    for record in report["shards"]:
        shard = Path(record["path"])
        check(plan.digest(shard) == record["sha256"], shard)
        for r in pq.read_table(shard).to_pylist():
            sid, d = r["security_id"], r["observation_date"]
            expected = required.pop((sid, d))
            check(all(r[k] == v for k, v in expected.items()), (sid, d))
            check(r["lag_day"] == lag[d] and r["release_state"] == "HELD_CLOCK"
                  and r["actual_available_at"] is None and not r["strict_known_at_proven"]
                  and datetime.fromisoformat(r["cutoff_utc"]) == next_close[d] + timedelta(seconds=1), d)
            prices = []
            for side, day in (("lag", lag[d]), ("current", d)):
                source = lookup.get((sid, day))
                if source is None:
                    check(r[side+"_source_row_id"] is None and r[side+"_close"] is None, (sid, day))
                    continue
                line, ticker, value = source
                check(line == r[side+"_source_row_id"] and ticker == r[side+"_ticker"]
                      and float(value) == r[side+"_close"] and r[side+"_modeled_available_at"] == next_close[day],
                      (sid, day, line))
                prices.append(value)
            if len(prices) < 2:
                check(r["numerical_status"] == "MISSING_REQUIRED_ENDPOINT" and r["modeled_roc_pct"] is None, sid)
            else:
                check(min(prices) > 0 and r["numerical_status"] == "VALID", sid)
                pct = (prices[1]-prices[0])*100/prices[0]
                delta = abs(Decimal(str(r["modeled_roc_pct"])) - pct)
                check(delta <= Decimal("1e-10") + abs(pct)*Decimal("1e-12"), (sid, d, delta))
                err = max(err, delta)
            counts[r["numerical_status"]] += 1
    check(not required and dict(counts) == report["counts"], "key mismatch")
    result = dict(batch=binding["batch"], scope="MODEL_ARITHMETIC_ONLY", strict_known_at_proven=False,
                  max_absolute_percentage_points=str(err), source_rows_scanned=offset, counts=dict(counts),
                  verifier_sha256=plan.digest(Path(__file__)), receipt_sha256=plan.digest(folder/"试算回执.json"))
    dest = folder / "原始行情独立核对.json"
    plan.require_external_output(dest)
    if not dest.exists():
        plan.put_json(dest, result)
    check(plan.load(dest) == result, dest)
    print(result)


if __name__ == "__main__":
    plan.verify_plan_files()
    folder = Path(plan.select(sys.argv[1])["batch_root"]) / "模型复算"
    plan.require_external_output(folder)
    with plan.external_output_lock(folder / "run.lock"):
        verify(folder)
