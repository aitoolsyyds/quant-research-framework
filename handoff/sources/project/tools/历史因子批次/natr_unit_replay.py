"""Independent decimal replay for every unit-flagged NATR observation."""
from decimal import Decimal,localcontext
from pathlib import Path
import pandas as pd
import pyarrow as pa
import pyarrow.compute as pc
import pyarrow.parquet as pq
from unit_primary import OUT as SEC,body
from daily_scope import check,pinned
from natr_history import ROOT,PROFILES
from month_scope import publish,calendar,CAL
from roc_trial import commit
import 计划 as p

OUT=ROOT/"分拆逐日复算-v1"


def evidence():
    meta=p.load(SEC/"日期复核.json")
    dates=pd.read_parquet(pinned(meta["dates"]))[["security_id","ticker","sec_day","accepted","acc"]]
    docs=p.load(SEC/"前身申报.json")["records"]
    texts={k:body(pinned(v)) for k,v in docs.items()}
    rules={
      "0001213900-17-006844":("SHARADAR:123498","FRMM","2017-06-27","commencing on June 27, 2017","KBLMU"),
      "0001213900-17-008670":("SHARADAR:123005","STR","2017-08-15","commencing on August 15, 2017","OSPRU")}
    check("May 2, 2017" in texts["0001213900-18-003632"] and
          "Commencing on June 27, 2017" in texts["0001213900-20-008783"],"KBLM conflict")
    check("converted into the right to receive 1 share of New Sitio Class A Common Stock" in
          texts["0001193125-22-314837"] and "Former Sitio" in texts["0001193125-22-314836"],"STR merger")
    for acc,(sid,symbol,day,marker,unit) in rules.items():
        check(marker in texts[acc] and unit in texts[acc],acc)
        dates.loc[len(dates)]=[sid,symbol,day,docs[acc]["acceptance"],acc]
    check(dates.security_id.is_unique and len(dates)==10,"issuer scope")
    base=pd.read_parquet(pinned(meta["exposure"]))
    return dates,base[base.source=="TALIB::NATR"]


def raw_quotes(path,symbols):
    chunks=[]
    offset=0
    for b in pq.ParquetFile(path).iter_batches(columns=["ticker","date","high","low","close","volume"],batch_size=131072):
        m=pc.is_in(b.column("ticker"),value_set=pa.array(symbols))
        if pc.any(m).as_py():
            df=b.filter(m).to_pandas()
            df["ordinal"]=pc.indices_nonzero(m).to_numpy()+offset
            chunks.append(df)
        offset+=len(b)
    result=pd.concat(chunks,ignore_index=True)
    check(not result.duplicated(["ticker","date"]).any(),"raw duplicate")
    return result


def replay(frame,days):
    prior=None
    atr=Decimal(0)
    output={}
    for i,day in enumerate(days):
        row=frame.loc[day]
        high,low,close=map(Decimal,[row.high,row.low,row.close])
        check(high>=low>0 and close>0,day)
        if prior is not None:
            spread=max(prior,high)-min(prior,low)
            if i<=14:
                atr+=spread
                if i==14:
                    atr/=14
            else:
                atr=(atr*13+spread)/14
            if i>=14:
                output[day]=float(atr*100/close)
        prior=close
    return output


def run():
    p.verify_plan_files()
    dates,keys=evidence()
    sources=p.load(p.PLAN/"公共输入候选索引.json")
    manifest=Path(sources["price"]["path"])
    raw=Path(p.load(manifest)["source"]["path"])
    master=Path(sources["security"]["path"])
    pins=[Path(__file__),CAL,manifest,master,raw,SEC/"日期复核.json",SEC/"前身申报.json"]+[
          ROOT/k/"汇总.json" for k in PROFILES]
    commit(OUT/"输入.json",{str(f):p.digest(f) for f in pins})
    ids=pd.read_csv(master,dtype=str,keep_default_na=False)
    check(len(dates.merge(ids,on=["security_id","ticker"],validate="1:1"))==10,"symbol mapping")
    quotes=raw_quotes(raw,dates.ticker.tolist())
    parts=[]
    for version in PROFILES:
        for r in p.load(ROOT/version/"汇总.json")["months"]:
            f=pq.ParquetFile(pinned(r)).read(columns=["security_id","observation_date","seed_date","cutoff_utc",
                "formula_version","modeled_natr_pct","release_state"]).to_pandas()
            parts.append(f[f.security_id.isin(dates.security_id) & f.modeled_natr_pct.notna()])
    data=keys[["security_id","observation_date","version","event"]].merge(pd.concat(parts),
            on=["security_id","observation_date"],validate="1:1")
    check(len(data)==len(keys)==12783 and data.version.eq(data.formula_version).all(),"scope")
    sessions=calendar()
    results=[]
    with localcontext() as ctx:
        ctx.prec=40
        for item in dates.itertuples():
            rows=data[data.security_id==item.security_id].copy()
            check(rows.seed_date.nunique()==1,item.ticker)
            seed=rows.seed_date.iloc[0]
            bars=quotes[quotes.ticker==item.ticker].set_index("date").sort_index()
            days=[d for d in sessions if seed<=d<=rows.observation_date.max()]
            check(days[0]==seed and set(days)<=set(bars.index),item.ticker)
            values=replay(bars,days)
            clean=[d for d in days if d>=item.sec_day]
            alternative=values if clean==days else replay(bars,clean)
            rows["raw_ordinal"]=rows.observation_date.map(bars.ordinal)
            rows["raw_seed_ordinal"]=int(bars.at[seed,"ordinal"])
            rows["seed_volume"]=int(Decimal(bars.at[seed,"volume"]))
            rows["ticker"]=item.ticker
            rows["sec_day"]=item.sec_day
            rows["accession"]=item.acc
            rows["sec_visible"]=pd.to_datetime(rows.cutoff_utc,utc=True)>=pd.Timestamp(item.accepted)
            rows["recomputed"]=rows.observation_date.map(values)
            rows["sensitivity_only"]=rows.observation_date.map(alternative)
            rows["pre_separation_sessions"]=len(days)-len(clean)
            rows["absolute_error"]=(rows.recomputed-rows.modeled_natr_pct).abs()
            rows["seed_effect"]=(rows.recomputed-rows.sensitivity_only).abs()
            check(rows.absolute_error.notna().all() and rows.absolute_error.max()<1e-10,item.ticker)
            results.append(rows)
    output=pd.concat(results,ignore_index=True)
    check(output.release_state.eq("HELD_CLOCK").all(),"release")
    held=output[output.pre_separation_sessions>0]
    print(output.groupby(["ticker","pre_separation_sessions","seed_volume"]).size())
    report=dict(binding=p.digest(OUT/"输入.json"),max_error=float(output.absolute_error.max()),
        start_before=int(len(held)),start_after=int(len(output)-len(held)),late=int((~output.sec_visible).sum()),
        sensitivity_max=float(held.seed_effect.max()),sensitivity_gt_1e_10=int((held.seed_effect>1e-10).sum()),
        strict_known_at_proven=False,
        values=publish(OUT/"逐日复核.parquet",pa.Table.from_pandas(output,preserve_index=False)))
    commit(OUT/"汇总.json",report)
    print(report)


if __name__=="__main__":
    p.require_external_output(OUT)
    OUT.mkdir(parents=True,exist_ok=True)
    with p.external_output_lock(OUT/"run.lock"):
        run()
