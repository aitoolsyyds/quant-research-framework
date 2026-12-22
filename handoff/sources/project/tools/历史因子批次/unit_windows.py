"""Full-pool retrospective SPAC unit exposure, no automatic historical exclusions."""
from collections import Counter
from pathlib import Path
import pandas as pd
import pyarrow as pa
import pyarrow.parquet as pq
import 计划 as p
from daily_scope import check,pinned
from month_scope import calendar,publish,CAL
from gp_api_check import OUT as API
from mvp_audit import OUT as AUDIT
from momentum_history import OUT as MOM
from roc_trial import commit

OUT=p.PLAN/"首批证券沿革-v1"
END="2025-12-31"


def events(action_path):
    meta=p.load(API/"API全历史核对.json")["sha256"]
    tables={}
    for name in ["actions","tickers"]:
        path=pinned(dict(path=API/(name+".zip"),sha256=meta[name+".zip"]))
        tables[name]=pd.read_csv(path,dtype=str,keep_default_na=False)
    ids=tables["tickers"].query("table=='stocks'").copy()
    ids["security_id"]="SHARADAR:"+ids.permaticker
    a=tables["actions"]
    sep=a[(a.action=="spacunitseparation") & (a.date<="2026-01-02")].merge(
        ids[["ticker","security_id","firstpricedate"]],on="ticker",how="left",validate="m:1")
    check(sep.security_id.notna().all(),"unmapped event")
    prior=pq.read_table(action_path,filters=[("action","=","spacunitseparation")]).to_pandas()
    prior["security_id"]="SHARADAR:"+prior.permaticker.astype(str)
    prior["date"]=prior.date.astype(str)
    prior=prior[prior.date<="2026-01-02"]
    compare=sep.merge(prior[["security_id","date","contraticker"]],how="outer",indicator=True,
                      on=["security_id","date","contraticker"],validate="1:1")
    compare["both_sources"]=compare.pop("_merge").eq("both")
    compare["on_session"]=compare.date.isin(calendar())
    compare["event_count"]=compare.groupby("security_id").date.transform("size")
    compare["in_period"]=compare.date.between("2015-01-01",END)
    return compare


def run():
    p.verify_plan_files()
    action=Path(p.load(p.PLAN/"公共输入候选索引.json")["actions"]["path"])
    inputs=[Path(__file__),action,API/"API全历史核对.json",CAL,AUDIT/"汇总.json",MOM/"汇总.json"]
    commit(OUT/"输入.json",{str(f):p.digest(f) for f in inputs})
    ev=events(action)
    axis=ev.sort_values("date").drop_duplicates("security_id",keep="last").set_index("security_id")
    scope=p.load(AUDIT/"汇总.json")
    idx=pd.read_parquet(pinned(scope["index"]))
    check(len(idx)==528 and idx.batch_id.is_unique,"batches")
    ends={r["month"]:r["endpoint_dates"] for r in p.load(MOM/"汇总.json")["months"]}
    totals=Counter()
    all_rows=[]
    summary=[]
    for t in idx.itertuples():
        cols=["security_id","observation_date",t.value_column]
        start_col={"TALIB::ROC":"lag_day","TALIB::NATR":"seed_date"}.get(t.source)
        if start_col:
            cols.append(start_col)
        f=pinned(dict(path=t.result,sha256=t.result_sha256))
        df=pq.ParquetFile(f).read(columns=cols).to_pandas()
        check(len(df)==t.keys and df[t.value_column].notna().sum()==t.numeric,t.batch_id)
        df=df[df.security_id.isin(axis.index)].copy()
        df["numeric"]=df.pop(t.value_column).notna()
        df["start"]=df.pop(start_col) if start_col else (ends[t.month][0] if t.source=="JKP153:ret_12_1" else df.observation_date)
        df["end"]=ends[t.month][-1] if t.source=="JKP153:ret_12_1" else df.observation_date
        df["event"]=df.security_id.map(axis.date)
        df=df[df.start<df.event].copy()
        df["kind"]="WINDOW_CROSSES"
        df.loc[df.end<df.event,"kind"]="ALL_INPUTS_EARLIER"
        df.loc[df.observation_date<df.event,"kind"]="OBSERVATION_EARLIER"
        df.loc[df.security_id.map(axis.event_count)>1,"kind"]="MULTIPLE_EVENTS"
        df["session_event"]=df.security_id.map(axis.on_session)
        df["both_sources"]=df.security_id.map(axis.both_sources)
        df["batch_id"]=t.batch_id
        df["source"]=t.source
        df["version"]=t.research_version
        df["decision"]="REVIEW_ONLY"
        totals[t.source]+=int(df.numeric.sum())
        summary.append(dict(batch=t.batch_id,source=t.source,month=t.month,rows=t.keys,values=t.numeric,
                            review=len(df),review_values=int(df.numeric.sum())))
        if len(df):
            all_rows.append(df)
    data=pd.concat(all_rows,ignore_index=True)
    check(not data.duplicated(["source","observation_date","security_id"]).any(),"duplicate")
    report=dict(inputs=p.digest(OUT/"输入.json"),counts=dict(totals),strict_known_at_proven=False,
        not_session=int((~ev.on_session & ev.in_period).sum()),in_period=int(ev.in_period.sum()),
        total_keys=sum(r["rows"] for r in summary),unconfirmed=int((~ev.both_sources).sum()))
    for name,frame in [("事件来源",ev),("逐批覆盖",pd.DataFrame(summary)),("窗口待核",data)]:
        report[name]=publish(OUT/(name+".parquet"),pa.Table.from_pandas(frame,preserve_index=False))
    commit(OUT/"汇总.json",report)
    print(totals,report["not_session"],report["in_period"],report["unconfirmed"])
    print(data[data.numeric].groupby(["source","kind"]).size())


if __name__=="__main__":
    p.require_external_output(OUT)
    OUT.mkdir(parents=True,exist_ok=True)
    with p.external_output_lock(OUT/"run.lock"):
        run()
