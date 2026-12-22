"""Read-only alignment of original quote strings, daily partitions and model clocks."""
import csv
from datetime import datetime, timezone
import gzip
from pathlib import Path

import numpy as np
import pyarrow as pa
import pyarrow.compute as pc
import pyarrow.parquet as pq

import 计划 as plan
from daily_scope import check, pinned
from roc_trial import commit

OUT = plan.LIBRARY / "公共输入/行情核对/full-daily-v1-r2"
FIELDS = ["close", "high", "low", "closeadj"]
EPOCH = datetime(1970, 1, 1, tzinfo=timezone.utc)


def audit():
    plan.verify_plan_files()
    src = plan.load(plan.PLAN / "公共输入候选索引.json")
    manifest = Path(src["price"]["path"])
    m = plan.load(manifest)
    check(m["data_complete"] and len(m["partitions"]) == 64, "manifest")
    cal = pinned(m["calendar"])
    master = pinned(m["source_master"])
    raw = Path(m["source"]["path"])
    securities = Path(m["security_index"])
    parts = m["partitions"] + [m["quarantine"]]
    files = [manifest, cal, master, raw, securities, Path(__file__)] + [Path(x["path"]) for x in parts]
    hashes = {str(f): plan.digest(f) for f in files}
    first = plan.LIBRARY / "批次/2015-01/price188/MVP首批/模型复算/试算输入.json"
    first_pins = plan.load(first)["inputs"]
    check(all(first_pins[f] == h for f, h in hashes.items() if f in first_pins), "January source drift")
    commit(OUT/"输入摘要.json", hashes)
    with gzip.open(cal, "rt") as f:
        sessions = {r["session_date"]: int((datetime.fromisoformat(r["close"]) - EPOCH).total_seconds())
                    for r in csv.DictReader(f)}
    days = np.array(list(sessions), dtype="datetime64[D]").astype("int32")
    times = np.array(list(sessions.values()), dtype=np.int64) * 10**9
    check(np.all(np.diff(days)>0), "sessions")
    symbols = list(plan.read_csv(securities))
    tickers = pa.array([r["ticker"] for r in symbols])
    ids = np.array([int(r["permaticker"]) for r in symbols] + [-1], dtype=np.int64)
    check(len(set(ids)) == len(ids) and len(set(tickers.to_pylist())) == len(symbols), "security axis")
    by_ticker = {r["ticker"]: int(r["permaticker"]) for r in plan.read_csv(master)}
    check(all(by_ticker[r["ticker"]] == int(r["permaticker"]) for r in symbols), "master identity")
    n = m["counts"]["rows"]
    native = np.empty(n, dtype=np.int64)
    dates = np.empty(n, dtype=np.int32)
    values = {k: np.empty(n, dtype=np.float64) for k in FIELDS}
    cursor = 0
    for b in pq.ParquetFile(raw).iter_batches(columns=["ticker", "date", *FIELDS], batch_size=262144):
        s = slice(cursor, cursor+len(b))
        native[s] = ids[pc.fill_null(pc.index_in(b.column(0), value_set=tickers), -1).to_numpy()]
        dates[s] = pc.cast(b.column(1), pa.date32()).view(pa.int32()).to_numpy()
        for i, name in enumerate(FIELDS, 2):
            values[name][s] = pc.cast(b.column(i), pa.float64()).to_numpy()
        cursor += len(b)
    check(cursor == n, "raw length")
    print("original rows", cursor, flush=True)
    visited = np.zeros(n, dtype=bool)
    modeled = 0
    mismatches = dict.fromkeys(FIELDS, 0)
    counts = {}
    for item in parts:
        path = Path(item["path"])
        file = pq.ParquetFile(path)
        check(file.metadata.num_rows == item["rows"], path)
        quarantine = item is parts[-1]
        cols = ["source_row_id", "permaticker", "date", "available_at", "bar_close_at", *FIELDS]
        frame = file.read(columns=cols)
        loc = frame["source_row_id"].to_numpy()
        check(loc.min() >= 0 and loc.max() < n and not visited[loc].any() and
              len(np.unique(loc)) == len(loc), path)
        visited[loc] = True
        check(np.all(dates[loc] == frame["date"].to_numpy().astype("int32")), "source dates")
        if quarantine:
            check(np.all(native[loc] == -1), "unexpected quarantined symbol")
            continue
        check(np.all(native[loc] == frame["permaticker"].to_numpy()) and np.all(native[loc]>0), path)
        pos = np.searchsorted(days, dates[loc])
        check(np.array_equal(days[pos], dates[loc]), "non-session")
        check(np.array_equal(times[pos], frame["bar_close_at"].to_numpy().astype("int64")), "close")
        check(np.array_equal(times[pos+1], frame["available_at"].to_numpy().astype("int64")), "modeled clock")
        check(len(np.unique(native[loc]*len(days)+pos)) == len(loc), "duplicate dates")
        for name in FIELDS:
            mismatches[name] += int(np.count_nonzero(values[name][loc] != frame[name].to_numpy()))
        modeled += len(loc)
        counts[path.name] = len(loc)
    check(visited.all() and modeled == m["counts"]["mapped"], "coverage")
    check(not any(mismatches.values()), mismatches)
    check(all(plan.digest(Path(k)) == h for k, h in hashes.items()), "changed during audit")
    result = dict(raw=n, mapped=modeled, quarantined=n-modeled, mismatches=mismatches,
                  partitions=counts, input_sha256=plan.digest(OUT/"输入摘要.json"),
                  snapshot=m["snapshot_id"], clock=m["units"]["availability"], strict_known_at_proven=False)
    commit(OUT/"行情核对.json", result)
    print(n, modeled, mismatches, flush=True)


if __name__ == "__main__":
    plan.require_external_output(OUT)
    OUT.mkdir(parents=True, exist_ok=True)
    with plan.external_output_lock(OUT/"audit.lock"):
        audit()

