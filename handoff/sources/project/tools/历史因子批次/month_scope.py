"""Versioned, shared monthly membership and modeled signal keys for the MVP."""
import csv
from datetime import datetime, timedelta
import gzip
from pathlib import Path
import pandas as pd
import pyarrow as pa
import pyarrow.parquet as pq
import 计划 as p
from daily_scope import check
from roc_trial import commit

BASE = p.LIBRARY / "公共输入/月末资格/v1"
SOURCES = p.load(p.PLAN / "公共输入候选索引.json")
ROSTER = Path(SOURCES["roster"]["path"])
CAL = Path(SOURCES["calendar"]["path"])
TASKS = p.PLAN / "MVP首批任务表.csv"


def publish(path, table):
    p.require_external_output(path)
    if not path.exists():
        with p.TemporaryDirectory(dir=path.parent) as temp:
            draft = Path(temp)/path.name
            pq.write_table(table,draft,compression="zstd")
            check(pq.read_table(draft).equals(table), draft)
            draft.rename(path)
    check(pq.read_table(path).equals(table),path)
    return dict(path=str(path),sha256=p.digest(path),rows=len(table))


def calendar():
    with gzip.open(CAL,"rt") as f:
        return {r["session_date"]:datetime.fromisoformat(r["close"]) for r in csv.DictReader(f)}


def prepare():
    p.verify_plan_files()
    check(p.digest(TASKS)==p.MVP_TABLE_SHA256, TASKS)
    check(p.digest(ROSTER)==p.load(p.PLAN/"首批输入覆盖预检-20261212.json")["roster_sha256"], ROSTER)
    sessions=calendar()
    ends={d[:7]:d for d in sessions}
    tasks=[r for r in p.read_csv(TASKS) if r["lane"] in ("month56","fiscal")]
    check(len(tasks)==264,"tasks")
    cols=["score_month","security_id","permaticker","last_month_session","eligibility_asof_session",
          "eligibility_asof_utc","eligible","eligibility_unknown","eligibility_reason","ticker_canonical"]
    df=pq.read_table(ROSTER,columns=cols,filters=[("score_month",">=",201501),("score_month","<=",202512)]).to_pandas()
    check(not df.duplicated(["score_month","security_id"]).any() and not (df.eligible&df.eligibility_unknown).any(),"unique")
    check(int(df.eligible.sum())==346942 and int(df.eligibility_unknown.sum())==55273,"scope")
    check((df.security_id=="SHARADAR:"+df.permaticker.astype(str)).all(),"permanent ID")
    groups=dict(tuple(df.groupby("score_month")))
    commit(BASE/"输入.json",dict(roster=p.digest(ROSTER),calendar=p.digest(CAL),plan=p.MVP_TABLE_SHA256,
                                 code=p.digest(Path(__file__)),strict_known_at_proven=False))
    receipts={}
    for task in tasks:
        month=task["month"]
        day=ends[month]
        group=groups[int(month.replace("-",""))]
        check(day==task["first_observation"]==task["last_observation"] and
              group.last_month_session.eq(day).all() and group.eligibility_asof_session.eq(day).all(),month)
        check((pd.to_datetime(group.eligibility_asof_utc,utc=True)==sessions[day]).all(),day)
        selected=group.loc[group.eligible].sort_values("permaticker")
        cutoff=(sessions[day]+timedelta(seconds=1)).isoformat()
        keys=pa.table(dict(security_id=selected.security_id,observation_date=pa.repeat(day,len(selected)),
                           source_id=pa.repeat(task["mvp_source_id"],len(selected)),component=pa.repeat(task["component"],len(selected)),
                           formula_version=pa.repeat(task["formula_version"],len(selected)),cutoff_utc=pa.repeat(cutoff,len(selected))))
        dest=BASE/task["batch_id"]
        dest.mkdir(exist_ok=True)
        record=publish(dest/"候选键.parquet",keys)
        record.update(unknown=int(group.eligibility_unknown.sum()),excluded=int((~group.eligible&~group.eligibility_unknown).sum()),
                      status="MODELED_SCOPE_ONLY")
        receipts[task["batch_id"]]=record
    commit(BASE/"月末范围.json",receipts)
    print(len(receipts),sum(x["rows"] for x in receipts.values()))


if __name__=="__main__":
    p.require_external_output(BASE)
    BASE.mkdir(parents=True,exist_ok=True)
    with p.external_output_lock(BASE/"run.lock"):
        prepare()

