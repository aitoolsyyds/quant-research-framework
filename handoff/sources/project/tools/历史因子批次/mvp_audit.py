"""Cross-check the research partitions against their original scope, never issue releases."""
from collections import Counter, defaultdict
from datetime import timedelta
from pathlib import Path
import json

import pyarrow as pa
import pyarrow.compute as pc
import pyarrow.parquet as pq

import 计划 as p
from daily_scope import check, pinned
from month_scope import BASE, TASKS, calendar, publish, CAL
from roc_trial import commit
from roc_history import OUT as ROC
from momentum_history import OUT as MOM
from gp_history import OUT as GP
from natr_history import ROOT, EARLY, FROZEN

OUT = p.PLAN / "首批研究核验-v1"
SPECS = {
    "TALIB::ROC": ([ROC], "modeled_roc_pct"),
    "TALIB::NATR": ([ROOT / EARLY, ROOT / FROZEN], "modeled_natr_pct"),
    "JKP153:gp_at": ([GP], "modeled_ratio"),
    "JKP153:ret_12_1": ([MOM], "modeled_return"),
}


def catalog():
    records = {}
    for source, (folders, _) in SPECS.items():
        for folder in folders:
            inp, summary = folder / "输入.json", folder / "汇总.json"
            binding, fingerprint = p.digest(inp), p.digest(summary)
            keys = p.load(inp).get("keys", {})
            for rec in p.load(summary)["months"]:
                month = Path(rec["path"]).stem
                key = source, month
                check(key not in records and rec["binding"] == binding, key)
                check(Path(rec["path"]).is_relative_to(folder), key)
                records[key] = rec, keys.get(month), str(inp), str(summary), fingerprint
    return records


def verify(task, record, scope, closes, following):
    bid, month, source = (task[x] for x in ("batch_id", "month", "mvp_source_id"))
    rec, ref, inputs, summary, digest = record
    daily = source.startswith("TALIB")
    if daily:
        proof = Path(task["batch_root"]) / "资格预检/候选键预检.json"
        meta = p.load(proof)
        check(meta["batch_id"] == bid and meta["status"] == "MODELED_SCOPE_ONLY" and
              meta["sha256"] == ref["sha256"] and meta["file"] == ref["path"] and
              meta["task_sha256"] == p.MVP_TABLE_SHA256, bid)
        unknown = meta["unknown_positions"]
    else:
        proof = BASE / "月末范围.json"
        ref = scope[bid]
        unknown = ref["unknown"]
    keys = pq.ParquetFile(pinned(ref)).read()
    value = SPECS[source][1]
    status = "reason" if source == "JKP153:gp_at" else "numerical_status"
    extra = ["numerical_state"] if status == "reason" else []
    data = pq.ParquetFile(pinned(rec)).read(columns=keys.column_names + [value,status,"release_state"] + extra)
    check(len(keys) == len(data) > 0 and not any(c.null_count for c in keys.columns), bid)
    version = EARLY if source == "TALIB::NATR" and month < "2018-01" else task["formula_version"]
    for col, expected in [("source_id",source),("component",task["component"]),
                          ("formula_version",task["formula_version"])]:
        check(pc.unique(keys[col]).to_pylist() == [expected], (bid,col))
    if version != task["formula_version"]:
        i = keys.schema.get_field_index("formula_version")
        keys = keys.set_column(i, keys.schema.field(i), pa.repeat(pa.scalar(version,type=keys.schema.field(i).type),len(keys)))
    check(data.select(keys.column_names).cast(keys.schema).equals(keys), (bid,"keys"))
    check(pc.unique(data["release_state"]).to_pylist() == ["HELD_CLOCK"], bid)
    if daily:
        check(pc.unique(data["strict_known_at_proven"]).to_pylist() == [False], bid)
    dates = [d for d in closes if d.startswith(month)]
    if not daily:
        dates = dates[-1:]
    check((dates[0], dates[-1],len(dates)) ==
          (task["first_observation"],task["last_observation"],int(task["observation_count"])), bid)
    cols = ["observation_date","cutoff_utc"] + (["qualification_asof_model"] if daily else [])
    times = keys.group_by(cols).aggregate([]).to_pylist()
    expected = set()
    for d in dates:
        close = closes[following[d] if daily else d]
        expected.add((d,(close+timedelta(seconds=1)).isoformat(),close.isoformat() if daily else None))
    check({(r[cols[0]],r[cols[1]],r.get("qualification_asof_model")) for r in times} == expected,(bid,"clock"))
    axis = keys.select(["security_id","observation_date"])
    check(len(axis.group_by(axis.column_names).aggregate([])) == len(axis), (bid,"duplicate"))
    valid = pc.is_valid(data[value])
    check(pc.all(pc.fill_null(pc.is_finite(data[value]),True)).as_py(), bid)
    check(pc.equal(data[status],"VALUE" if extra else "VALID").equals(valid), (bid,"state"))
    if extra:
        check(pc.equal(data["numerical_state"],"FINITE").equals(valid),bid)
    counts = {v["values"]:v["counts"] for v in pc.value_counts(data[status]).to_pylist()}
    check(Counter(counts) == Counter(rec["counts"]), (bid,counts))
    return axis, dict(batch_id=bid,parent=task["parent_batch_id"],month=month,source=source,
        component=task["component"],planned_version=task["formula_version"],research_version=version,
        sessions=len(dates),keys=len(keys),numeric=len(data)-data[value].null_count,
        missing=data[value].null_count,zeros=pc.sum(pc.equal(data[value],0)).as_py() or 0,
        outside_unknown=unknown,states=json.dumps(counts,sort_keys=True),release="HELD_CLOCK",
        scope=str(proof),scope_sha256=p.digest(proof),keys_path=ref["path"],keys_sha256=ref["sha256"],
        inputs=inputs,inputs_sha256=rec["binding"],summary=summary,summary_sha256=digest,
        result=rec["path"],result_sha256=rec["sha256"],value_column=value)


def run():
    p.verify_plan_files()
    check(p.digest(TASKS)==p.MVP_TABLE_SHA256,TASKS)
    definitions = {}
    for row in p.read_csv(p.PLAN/"指标与组件.csv"):
        if row["source_id"] in SPECS:
            pinned(dict(path=row["definition"],sha256=row["definition_sha256"]))
            definitions[row["source_id"]] = row
    records, scope, closes = catalog(), p.load(BASE/"月末范围.json"), calendar()
    following = dict(zip(closes,list(closes)[1:]))
    rows, pairs, yearly = [], {}, defaultdict(Counter)
    for task in p.read_csv(TASKS):
        source, month = task["mvp_source_id"],task["month"]
        check(all(task[k]==definitions[source][k] for k in ("formula_version","component")),source)
        axis, row = verify(task,records.pop((source,month)),scope,closes,following)
        group = month,source.startswith("TALIB")
        if group in pairs:
            check(pairs.pop(group).equals(axis),group)
        else:
            pairs[group] = axis
        for field in ("receipt","input_binding","execution_binding"):
            row[field+"_exists"] = Path(task[field]).exists()
        rows.append(row)
        year = yearly[(source,month[:4])]
        year.update({k:row[k] for k in ("sessions","keys","numeric","missing","zeros","outside_unknown")})
        year.update(months=1,other_version=int(row["planned_version"]!=row["research_version"]))
        if len(rows)%48==0:
            print(month,len(rows))
    check(not records and not pairs and len(rows)==528 and len(yearly)==44 and
          all(v["months"]==12 for v in yearly.values()),"coverage")
    by_year = [dict(source=s,year=y,**v) for (s,y),v in sorted(yearly.items())]
    report = dict(task_sha256=p.digest(TASKS),calendar_sha256=p.digest(CAL),code_sha256=p.digest(Path(__file__)),
        index=publish(OUT/"逐批索引.parquet",pa.Table.from_pylist(rows)),
        years=publish(OUT/"逐年覆盖.parquet",pa.Table.from_pylist(by_year)),
        totals={k:sum(r[k] for r in rows) for k in ("keys","numeric","missing","zeros","receipt_exists",
                "input_binding_exists","execution_binding_exists")},
        alternative_version_months=sum(v["other_version"] for v in yearly.values()),
        same_frequency_pairs=264,strict_known_at_proven=False,release="HELD_CLOCK")
    commit(OUT/"汇总.json",report)
    print(report["totals"])


if __name__=="__main__":
    p.require_external_output(OUT)
    OUT.mkdir(parents=True,exist_ok=True)
    with p.external_output_lock(OUT/"run.lock"):
        run()
