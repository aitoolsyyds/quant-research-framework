"""Daily ROC numerical rehearsal. Modeled arrival alone never releases a live value."""
from collections import Counter
import csv
from datetime import date, datetime
import gzip
import importlib.util
from pathlib import Path
import sys
from tempfile import TemporaryDirectory

import pyarrow as pa
import pyarrow.parquet as pq

from daily_scope import check, pinned
import 计划 as plan

KERNEL = plan.BOARD / "研究推进_2026-12-01/阶段6并行演算_2026-12-01_v1/A_下一批价格计算_v1/price_kernel.py"
KERNEL_SHA = "d8931130a16f202f926c99c3ea9ec81f418263f79b20641a9ec57622baf6b839"


def commit(path, obj):
    plan.require_external_output(path)
    if not path.exists():
        with TemporaryDirectory(dir=path.parent) as work:
            tmp = Path(work) / path.name
            plan.put_json(tmp, obj)
            check(plan.load(tmp) == obj, tmp)
            tmp.rename(path)
    check(plan.load(path) == obj, path)


def freeze(task, out):
    keys_dir = Path(task["batch_root"]) / "资格预检"
    receipt = keys_dir / "候选键预检.json"
    scope = plan.load(receipt)
    keys = pinned(dict(path=scope["file"], sha256=scope["sha256"]))
    check(scope["batch_id"] == task["batch_id"] and scope["task_sha256"] == plan.MVP_TABLE_SHA256
          and scope["status"] == "MODELED_SCOPE_ONLY", receipt)
    check(plan.digest(Path(scope["audit"])) == scope["audit_sha256"], "scope evidence")
    inputs = plan.load(plan.PLAN / "公共输入候选索引.json")
    paths = {k: Path(inputs[k]["path"]) for k in task["input_ids"].split(",")}
    manifest = plan.load(paths["price"])
    check(manifest["data_complete"] and len(manifest["partitions"]) == 64, "price coverage")
    check(plan.digest(KERNEL) == KERNEL_SHA, "kernel")
    definition = next(r for r in plan.read_csv(plan.PLAN / "指标与组件.csv") if r["source_id"] == "TALIB::ROC")
    check(plan.digest(Path(definition["definition"])) == definition["definition_sha256"], "formula")
    contract = KERNEL.with_name("contract.json")
    check(plan.load(contract)["version"] == definition["formula_version"] == task["formula_version"]
          and plan.json.loads(task["parameters"]) == {"timeperiod": 10}, "period")
    files = [*paths.values(), keys, receipt, Path(scope["audit"]), Path(__file__), KERNEL,
             contract, Path(definition["definition"]), plan.PLAN / "MVP首批任务表.csv",
             Path(manifest["source"]["path"]), Path(manifest["security_index"])]
    files.extend(Path(item["path"]) for item in manifest["partitions"])
    pins = {str(f): plan.digest(f) for f in files}
    binding = dict(batch=task["batch_id"], mode="MODELED_ONLY", snapshot=manifest["snapshot_id"],
                   inputs=pins, candidate_count=scope["keys"], model=manifest["units"]["availability"],
                   source=manifest["source"]["path"], calendar=str(paths["calendar"]), keys=str(keys),
                   securities=manifest["security_index"], unknown_scope=scope["unknown_positions"])
    commit(out / "试算输入.json", binding)
    return binding, manifest


def quotes(manifest, start, end):
    fields = ["ticker", "date", "permaticker", "close", "source_row_id", "field_issue_mask", "available_at"]
    prices = {}
    for item in manifest["partitions"]:
        path = Path(item["path"])
        meta = pq.ParquetFile(path).metadata
        check(meta.num_rows == item["rows"] and path.stat().st_size == item["bytes"], path)
        table = pq.read_table(path, columns=fields, filters=[("date", ">=", date.fromisoformat(start)),
                                                          ("date", "<=", date.fromisoformat(end))])
        for row in table.to_pylist():
            key = (row["date"].isoformat(), row["permaticker"])
            check(key not in prices, key)
            prices[key] = dict(row, source_observation_present=True, assumed_available_at=row["available_at"])
    return prices


def calculate(keys, prices, lag, kernel):
    rows = []
    for key in keys:
        sid = int(key["security_id"].removeprefix("SHARADAR:"))
        ends = [prices.get((d, sid), {"source_observation_present": False})
                for d in (lag, key["observation_date"])]
        score = datetime.fromisoformat(key["cutoff_utc"])
        result = kernel.project_endpoint("TALIB::ROC", [ends[0]] + [None]*9 + [ends[1]], 10, score)
        row = dict(key, lag_day=lag, modeled_roc_pct=result["raw"], numerical_status=result["status"],
                   release_state="HELD_CLOCK", actual_available_at=None)
        for tag, end in zip(("lag", "current"), ends):
            for field in ("source_row_id", "close", "field_issue_mask", "available_at", "ticker"):
                label = "modeled_available_at" if field == "available_at" else field
                row[tag + "_" + label] = end.get(field)
        rows.append(row)
    return pa.Table.from_pylist(rows)

def run(task, out, limit):
    binding, manifest = freeze(task, out)
    binding_sha = plan.digest(out / "试算输入.json")
    spec = importlib.util.spec_from_file_location("frozen_roc", KERNEL)
    kernel = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(kernel)
    with gzip.open(binding["calendar"], "rt") as f:
        sessions = [r["session_date"] for r in csv.DictReader(f)]
    days = [d for d in sessions if d.startswith(task["month"])]
    check(len(days) == int(task["observation_count"]), "sessions")
    lag = {d: sessions[sessions.index(d)-10] for d in days}
    keys = pq.read_table(binding["keys"]).to_pandas()
    check(not keys.duplicated(list(plan.KEY)).any() and len(keys) == binding["candidate_count"], "key coverage")
    check(set(keys.observation_date) == set(days) and not keys.strict_known_at_proven.any(), "scope")
    prices = None
    counts = Counter()
    shards = []
    for d in days:
        path = out / (d + ".parquet")
        receipt = out / (d + ".json")
        if receipt.exists():
            record = plan.load(receipt)
            check(record["binding"] == binding_sha and record["path"] == str(path), receipt)
            pinned(record)
        else:
            if prices is None:
                prices = quotes(manifest, lag[days[0]], days[-1])
            rows = keys[keys.observation_date == d].to_dict("records")
            table = calculate(rows, prices, lag[d], kernel)
            plan.require_external_output(path)
            if not path.exists():
                with TemporaryDirectory(dir=out) as work:
                    tmp = Path(work) / path.name
                    pq.write_table(table, tmp, compression="zstd")
                    check(pq.read_table(tmp).equals(table), tmp)
                    tmp.rename(path)
            check(pq.read_table(path).equals(table), path)
            record = dict(path=str(path), sha256=plan.digest(path), binding=binding_sha,
                          counts=dict(Counter(table["numerical_status"].to_pylist())))
            commit(receipt, record)
        counts.update(record["counts"])
        shards.append(record)
        if len(shards) == limit:
            print("CHECKPOINT", d, counts, flush=True)
            return
    check(sum(counts.values()) == len(keys), counts)
    commit(out / "试算回执.json", dict(binding=binding_sha, shards=shards, counts=dict(counts),
                                    release_state="HELD_CLOCK", strict_known_at_proven=False))
    print("MODELED_ONLY", len(shards), counts)


if __name__ == "__main__":
    plan.verify_plan_files()
    task = plan.select(sys.argv[1])
    check(task["lane"] == "price188" and task["mvp_source_id"] == "TALIB::ROC", sys.argv[1])
    out = Path(task["batch_root"]) / "模型复算"
    plan.require_external_output(out)
    out.mkdir(parents=True, exist_ok=True)
    with plan.external_output_lock(out / "run.lock"):
        run(task, out, int(sys.argv[2]) if len(sys.argv) > 2 else None)

