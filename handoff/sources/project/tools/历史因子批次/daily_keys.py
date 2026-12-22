"""Build provisional daily technical keys from the modeled eligibility state."""
import sys
from pathlib import Path
import pyarrow as pa
import pyarrow.parquet as pq
import numpy as np

import daily_scope as scope
from daily_scope import check
import 计划 as plan


def prepare(batch):
    plan.verify_plan_files()
    task = plan.select(batch)
    check(task["lane"] in ("price188", "price77") and batch.endswith("-mvp"), batch)
    out = Path(task["batch_root"]) / "资格预检"
    plan.require_external_output(out)
    source = plan.digest(Path(scope.__file__))
    proof = scope.OUT / ("逐日资格核对-" + source[:12] + ".json")
    audit = plan.load(proof)
    check(audit["code_sha256"] == source and audit["source_sha256"] == scope.SHA, proof)
    check(not any(audit["monthly_mismatches"].values()), "monthly qualification mismatch")
    month = task["month"]
    days = [r for r in audit["days"] if r["observation"].startswith(month)]
    calendar = [r["trade_date"] for r in plan.read_csv(plan.PLAN / "交易日.csv") if r["month"] == month]
    check([d["observation"] for d in days] == calendar and len(days) == int(task["observation_count"]), batch)
    root = plan.load(scope.pinned({"path": scope.INDEX, "sha256": scope.SHA}))
    ref = root["years"][month[:4]]
    idx = plan.load(scope.pinned(ref["index"]))
    with np.load(scope.pinned(ref["array"]), allow_pickle=False) as arrays:
        ids, states = arrays["native"], arrays["state"]
    tables = []
    for day in days:
        i = day["row_index"]
        appt = idx["appointments"][i]
        date = day["observation"]
        check(appt["observation_session"] == date and appt["qualification_asof_at"] == day["modeled_close"], date)
        eligible = ids[states[i] == scope.CODES["ELIGIBLE"]]
        check(len(eligible) == day["ELIGIBLE"] == len(set(eligible)), date)
        fixed = dict(observation_date=date, source_id=task["mvp_source_id"], component=task["component"],
                     formula_version=task["formula_version"], cutoff_utc=appt["score_at"],
                     qualification_asof_model=day["modeled_close"], strict_known_at_proven=False)
        tables.append(pa.table({"security_id": [f"SHARADAR:{sid}" for sid in eligible],
                                **{k: pa.repeat(v, len(eligible)) for k, v in fixed.items()}}))
    table = pa.concat_tables(tables)
    out.mkdir(parents=True, exist_ok=True)
    with plan.external_output_lock(out / "prepare.lock"):
        path = out / "模型时钟候选键.parquet"
        plan.require_external_output(path)
        if not path.exists():
            with plan.TemporaryDirectory(dir=out) as folder:
                draft = Path(folder) / path.name
                pq.write_table(table, draft, compression="zstd")
                check(pq.read_table(draft).equals(table), draft)
                draft.rename(path)
        check(pq.read_table(path).equals(table), path)
        report = dict(batch_id=batch, status="MODELED_SCOPE_ONLY", keys=len(table),
                      unknown_positions=sum(d["UNKNOWN"] for d in days), sessions=len(days),
                      file=str(path), sha256=plan.digest(path), audit=str(proof), audit_sha256=plan.digest(proof),
                      code_sha256=plan.digest(Path(__file__)), task_sha256=plan.MVP_TABLE_SHA256,
                      actual_available_at=None, strict_known_at_proven=False)
        receipt = out / "候选键预检.json"
        if not receipt.exists():
            plan.put_json(receipt, report)
        check(plan.load(receipt) == report, receipt)
        print(batch, len(table), report["unknown_positions"], report["sha256"])


if __name__ == "__main__":
    prepare(sys.argv[1])
