"""Retrospective issuer-transition audit. Never assign a historical signal using future events."""
from pathlib import Path
import pandas as pd
import pyarrow as pa
import pyarrow.parquet as pq
from gp_api_check import OUT as API
from gp_sources import STORE
from xela_evidence import OUT as XELA,ACCS,body
from mvp_audit import OUT as AUDIT
from unit_windows import OUT as INDEX
from momentum_history import OUT as MOM
from month_scope import publish,calendar,CAL
from daily_scope import check,pinned
from roc_trial import commit
import 计划 as p

OUT=INDEX/"合并窗口-v1"
SID="SHARADAR:171049"
FIRST="2015-03-09"
SWITCH="2017-07-13"


def events():
    docs=p.load(XELA/"原件.json")["docs"]
    text=[body(pinned(docs[k])) for k in ACCS]
    check(all("common stock and warrants commenced public trading on March 9, 2015" in v for v in text[:2]),"QPAC")
    check(all("On July 12, 2017, Exela Technologies, Inc. (formerly known as Quinpario Acquisition Corp. 2)" in v
              for v in text[2:4]),"issuer")
    check('Exela began trading under the ticker "XELA" on the Nasdaq stock market on July 13, 2017' in text[-1],"XELA")
    check("accounted for as a reverse merger" in text[-1],"merger treatment")
    hashes=p.load(API/"API全历史核对.json")["sha256"]
    def read(name):
        return pd.read_csv(pinned(dict(path=API/name,sha256=hashes[name])),dtype=str,keep_default_na=False)
    a,t=read("actions.zip"),read("tickers.zip")
    ev=a[a.action.eq("spacmerger") & a.date.between("2014-01-01","2025-12-31")].copy()
    ev=ev.merge(t[t.table=="stocks"][["ticker","permaticker"]],how="left",on="ticker",validate="1:1")
    check(ev.permaticker.notna().all() and ev.permaticker.is_unique,"mapping")
    ev["security_id"]="SHARADAR:"+ev.permaticker
    ev["boundary"]=ev.date
    ev["evidence"]="VENDOR_DATE_ONLY"
    ev["trading_day"]=ev.date.isin(calendar())
    check(ev.loc[ev.security_id==SID,"ticker"].item()=="XELA","XELA mapping")
    ev.loc[ev.security_id==SID,"boundary"]=SWITCH
    ev.loc[ev.security_id==SID,"evidence"]="SEC_FIRST_TRADING_DATE"
    return ev


def inputs(t,df,periods,endpoints):
    if t.source=="TALIB::ROC":
        return df.lag_day,df.observation_date
    if t.source=="TALIB::NATR":
        return df.seed_date,df.observation_date
    if t.source=="JKP153:ret_12_1":
        days=endpoints[t.month]
        check(len(days)==12 and days==sorted(days),t.month)
        return days[0],days[-1]
    check(t.source=="JKP153:gp_at","source")
    selected=df.annual_ordinals.where(df.route.eq("ARY"),df.quarter_ordinals)
    check(df.route.isin(["ARY","ARQ"]).all(),"fiscal route")
    starts=[]
    for sid,dim,ordinals,report in zip(df.security_id,df.route,selected,df.reportperiod,strict=True):
        records=[periods[int(k)] for k in ordinals]
        check(len(records)==(1 if dim=="ARY" else 4) and all(x[0]==sid and x[1]==dim for x in records),"fiscal inputs")
        dates=[x[2] for x in records]
        check(max(dates)==report,"report end")
        starts.append(min(dates))
    return starts,df.reportperiod


def run():
    p.verify_plan_files()
    files=[Path(__file__),CAL,XELA/"原件.json",API/"API全历史核对.json",AUDIT/"汇总.json",
           STORE/"版本索引.json",INDEX/"汇总.json",MOM/"汇总.json"]
    commit(OUT/"输入.json",{str(f):p.digest(f) for f in files})
    ev=events()
    lookup=ev.set_index("security_id").boundary
    prior=pd.read_parquet(pinned(p.load(INDEX/"汇总.json")["窗口待核"]))
    prior=prior[prior.numeric][["security_id","source","observation_date"]]
    prior["unit_review"]=True
    facts=pd.read_parquet(pinned(p.load(STORE/"版本索引.json")["pins"]["财报版本"]))
    periods={r.ordinal:(r.security_id,r.dimension,r.reportperiod) for r in facts.itertuples()}
    ends={r["month"]:r["endpoint_dates"] for r in p.load(MOM/"汇总.json")["months"]}
    idx=pd.read_parquet(pinned(p.load(AUDIT/"汇总.json")["index"]))
    check(len(idx)==528 and idx.batch_id.is_unique,"scope")
    batches=[]
    relevant=[]
    extra={"TALIB::ROC":["lag_day"],"TALIB::NATR":["seed_date"],"JKP153:ret_12_1":[],
           "JKP153:gp_at":["route","annual_ordinals","quarter_ordinals","reportperiod"]}
    for t in idx.itertuples():
        src=pinned(dict(path=t.result,sha256=t.result_sha256))
        frame=pq.ParquetFile(src).read(columns=["security_id","observation_date","cutoff_utc",t.value_column]+extra[t.source]).to_pandas()
        check(len(frame)==t.keys and frame[t.value_column].notna().sum()==t.numeric,t.batch_id)
        df=frame[frame.security_id.isin(lookup.index)&frame[t.value_column].notna()].copy()
        batches.append(dict(batch=t.batch_id,keys=t.keys,numeric=t.numeric,matched=len(df)))
        if df.empty:
            continue
        df["input_start"],df["input_end"]=inputs(t,df,periods,ends)
        df["boundary"]=df.security_id.map(lookup)
        df["source"]=t.source
        df["batch"]=t.batch_id
        df["version"]=t.research_version
        df["state"]="AFTER"
        df.loc[df.input_start<df.boundary,"state"]="CROSS"
        df.loc[df.input_end<df.boundary,"state"]="INPUTS_PREDECESSOR"
        df.loc[df.observation_date<df.boundary,"state"]="PREDECESSOR"
        df["value"]=df[t.value_column]
        relevant.append(df[["source","batch","version","security_id","observation_date","cutoff_utc","input_start",
                            "input_end","boundary","state","value"]])
    allrows=pd.concat(relevant,ignore_index=True).merge(prior,how="left",on=["security_id","source","observation_date"],validate="1:1")
    allrows["unit_review"]=allrows.unit_review.eq(True)
    check(len(allrows)==sum(v["matched"] for v in batches),"population")
    affected=allrows[allrows.state.isin(["CROSS","INPUTS_PREDECESSOR"])].copy()
    x=allrows[allrows.security_id==SID].copy()
    check(x.observation_date.min()>=FIRST,"pre-QPAC observations")
    x["historical_symbol"]=x.observation_date.lt(SWITCH).map({True:"QPAC",False:"XELA"})
    x["filing_available"]=pd.to_datetime(x.cutoff_utc,utc=True)>=pd.to_datetime(
        x.historical_symbol.map({"QPAC":p.load(XELA/"原件.json")["docs"][ACCS[0]]["accepted"],
                               "XELA":p.load(XELA/"原件.json")["docs"][ACCS[-1]]["accepted"]}),utc=True)
    check(len(x[x.unit_review])==622,"prior flags")
    print(x[x.unit_review].groupby(["source","state"]).size())
    print(affected.groupby(["source","state"]).size(),len(affected),affected.unit_review.sum())
    result=dict(inputs=p.digest(OUT/"输入.json"),symbols=allrows.security_id.nunique(),matched=len(allrows),
        prior_overlap=int(affected.unit_review.sum()),strict_known_at_proven=False,
        scope="Screen only. Fiscal inputs use selected report end dates, not flow start dates. Vendor events need originals.")
    for name,data in [("事件",ev),("覆盖",pd.DataFrame(batches)),("跨合并待核",affected),("QPAC逐键",x)]:
        result[name]=publish(OUT/(name+".parquet"),pa.Table.from_pandas(data,preserve_index=False))
    commit(OUT/"汇总.json",result)


if __name__=="__main__":
    p.require_external_output(OUT)
    OUT.mkdir(parents=True,exist_ok=True)
    with p.external_output_lock(OUT/"run.lock"):
        run()
