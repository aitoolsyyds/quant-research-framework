"""Full ROC arithmetic under the historical model clock only."""
from collections import Counter
from pathlib import Path
import sys
import numpy as np
import pyarrow as pa
import pyarrow.parquet as pq
import 计划 as plan
import price_grid
from daily_scope import check, pinned
from roc_trial import commit, KERNEL, KERNEL_SHA

OUT = plan.LIBRARY / "指标/TALIB%3A%3AROC/研究试算/模型时钟-v1"


def compute(grid, keys):
    i, j = grid.positions(keys)
    check(i.min() >= 10, "warmup")
    close = grid.data["close"]
    lag, current = close[i-10,j], close[i,j]
    left, right = grid.loc[i-10,j], grid.loc[i,j]
    ok = (left >= 0) & (right >= 0)
    check(np.all(((grid.mask[i-10,j] | grid.mask[i,j])[ok] & 776) == 0), "endpoint quality")
    check(np.all((current[ok] > 0) & (lag[ok] > 0)), "price")
    values = (current / lag - 1.0)*100
    alt = (current[ok]-lag[ok])*100/lag[ok]
    check(np.allclose(values[ok], alt, atol=1e-10, rtol=1e-12), "arithmetic")
    return keys.append_column("lag_day", pa.array(np.array(grid.days)[i-10])).append_column(
        "lag_source_row_id", pa.array(left, mask=left<0)).append_column(
        "current_source_row_id", pa.array(right, mask=right<0)).append_column(
        "lag_close", pa.array(lag, mask=left<0)).append_column(
        "current_close", pa.array(current, mask=right<0)).append_column(
        "modeled_roc_pct", pa.array(values, mask=~ok)).append_column(
        "numerical_status", pa.array(np.where(ok, "VALID", "MISSING_REQUIRED_ENDPOINT"))).append_column(
        "release_state", pa.repeat("HELD_CLOCK", len(keys)))


def compare_first(task, table):
    base = Path(task["batch_root"]) / "模型复算"
    official = base / "试算回执.json"
    for proof, key in [("原始行情独立核对.json","receipt_sha256"), ("重跑核对.json","receipt")]:
        check(plan.load(base / proof)[key] == plan.digest(official), proof)
    old = pa.concat_tables([pq.read_table(pinned(r)) for r in plan.load(official)["shards"]])
    for name in table.column_names:
        check(table[name].cast(old[name].type).equals(old[name]), name)


def inputs():
    manifest = price_grid.verify_inputs()
    check(plan.digest(KERNEL) == KERNEL_SHA, KERNEL)
    table = plan.PLAN / "MVP首批任务表.csv"
    check(plan.digest(table) == plan.MVP_TABLE_SHA256, table)
    tasks = [r for r in plan.read_csv(table) if r["lane"] == "price188"]
    check(len(tasks) == 132, "months")
    paths = {}
    for r in tasks:
        receipt = Path(r["batch_root"]) / "资格预检/候选键预检.json"
        row = plan.load(receipt)
        check(row["batch_id"] == r["batch_id"] and row["task_sha256"] == plan.MVP_TABLE_SHA256, receipt)
        check(row["audit_sha256"] == plan.digest(Path(row["audit"])), "qualification audit")
        paths[r["month"]] = {"path": row["file"], "sha256": row["sha256"], "receipt": plan.digest(receipt)}
    commit(OUT/"输入.json", dict(mode="MODELED_ONLY", keys=paths, code=plan.digest(Path(__file__)),
                              grid=plan.digest(Path(price_grid.__file__)), kernel=KERNEL_SHA,
                              plan=plan.MVP_TABLE_SHA256, prices=plan.digest(price_grid.OUT/"行情核对.json")))
    return manifest, tasks, paths

def run(limit):
    m, tasks, paths = inputs()
    grid = price_grid.Grid(m, tasks[0]["first_observation"], tasks[-1]["last_observation"], ["close"], warmup=10)
    totals = Counter()
    proofs = []
    for task in tasks:
        month = task["month"]
        keys = pq.read_table(pinned(paths[month]))
        check(set(keys["formula_version"].to_pylist()) == {"MOM_ROC_direct_endpoint_real.1"}
              and set(keys["source_id"].to_pylist()) == {"TALIB::ROC"}
              and not any(keys["strict_known_at_proven"].to_pylist()), month)
        result = compute(grid, keys)
        if month == "2015-01":
            compare_first(task, result)
            print("first month matched", len(result), flush=True)
        path = OUT / (month + ".parquet")
        receipt = OUT / (month + ".json")
        plan.require_external_output(path)
        if not path.exists():
            with plan.TemporaryDirectory(dir=OUT) as work:
                tmp = Path(work)/path.name
                pq.write_table(result, tmp, compression="zstd")
                check(pq.read_table(tmp).equals(result), month)
                tmp.rename(path)
        check(pq.read_table(path).equals(result), path)
        counts = Counter(result["numerical_status"].to_pylist())
        record = dict(batch=task["batch_id"], path=str(path), sha256=plan.digest(path), counts=dict(counts),
                      binding=plan.digest(OUT/"输入.json"), strict_known_at_proven=False)
        commit(receipt, record)
        totals.update(counts)
        proofs.append(record)
        if month.endswith("-12") or len(proofs) == limit:
            print(month, totals, flush=True)
        if len(proofs) == limit:
            return
    check(sum(totals.values()) == 7265747, "coverage")
    price_grid.verify_inputs()
    commit(OUT/"汇总.json", dict(counts=dict(totals), months=proofs, strict_known_at_proven=False))


if __name__ == "__main__":
    plan.require_external_output(OUT)
    OUT.mkdir(parents=True, exist_ok=True)
    with plan.external_output_lock(OUT/"run.lock"):
        run(int(sys.argv[1]) if len(sys.argv)>1 else None)

