"""Reprice affected stock-months separately under two snapshots, never replace originals."""
from bisect import bisect_right
from collections import defaultdict
from pathlib import Path
import zipfile
import pandas as pd
import pyarrow as pa
import pyarrow.csv as csv
import pyarrow.parquet as pq
from gp_api_check import OUT as API, GP, STORE, FIELDS
from gp_history import month, select_branch, rules, flow
from daily_scope import check, pinned
from month_scope import calendar, publish, CAL
from roc_trial import commit
import 计划 as p

DEST=GP.parent/"财报快照影响-v1"
KEY=["security_id","dimension","date","reportperiod","calendardate","fiscalperiod","revenue","cor","gp","assets"]


def extract(ids, days, sessions):
    names=pd.read_csv(API/"tickers.zip",dtype=str,keep_default_na=False)
    names["security_id"]="SHARADAR:"+names.permaticker
    mapping=names.loc[(names.table=="fundamentals") & names.security_id.isin(ids)].set_index("ticker").security_id
    check(mapping.index.is_unique and set(mapping)==ids,"ticker mapping")
    offset=0
    parts=[]
    with zipfile.ZipFile(API/"fundamentals.zip") as archive, archive.open("fundamentals.csv") as stream:
        for batch in csv.open_csv(stream,read_options=csv.ReadOptions(block_size=8388608),
              convert_options=csv.ConvertOptions(include_columns=FIELDS,column_types={k:pa.string() for k in FIELDS})):
            df=batch.to_pandas()
            df["ordinal"]=range(offset,offset+len(df))
            offset+=len(df)
            take=df.ticker.isin(mapping.index) & df.dimension.isin(["ARY","ARQ"]) & (df.date<="2025-12-31")
            if take.any():
                parts.append(df.loc[take].copy())
    data=pd.concat(parts,ignore_index=True)
    data["security_id"]=data.ticker.map(mapping)
    data["modeled_utc"]=data.date.map(lambda d:sessions[days[bisect_right(days,d)]].isoformat())
    data["same_day_tie"]=data.duplicated(["security_id","dimension","reportperiod","date"],keep=False)
    return data.sort_values(["security_id","dimension","reportperiod","date","ordinal"])


def evaluate(frame,keys,anchors):
    history=defaultdict(list)
    for row in frame.itertuples(index=False):
        history[row.security_id,row.dimension].append(row)
    result=[]
    for k in keys.itertuples(index=False):
        sid=k.security_id
        branches={d:select_branch(d,history.get((sid,d),()),month(k.observation_date),k.cutoff_utc,anchors)
                  for d in ("ARY","ARQ")}
        chosen,why,needed=rules.resolve_merge(branches,flow.merge)
        absent=not any((sid,d) in history for d in branches)
        result.append(dict(exact=None if chosen["value"] is None else str(chosen["value"]),
                    route=chosen["dimension"],reason="NO_DIRECT_NATIVE_SOURCE" if absent else chosen["reason"],
                    reportperiod=chosen["reportperiod"],annual_ordinals=branches["ARY"]["rows"],
                    quarter_ordinals=branches["ARQ"]["rows"],merge=why))
    return pd.DataFrame(result)


def run():
    path=API/"财报全历史对照.json"
    base=p.load(path)
    for f,h in base["hashes"].items():
        check(p.digest(Path(f))==h,f)
    for f,h in p.load(GP/"输入.json")["pins"].items():
        check(p.digest(Path(f))==h,f)
    check(p.digest(CAL)==p.load(STORE/"输入.json")["files"][str(CAL)],"calendar")
    delta=pd.read_parquet(pinned(base["财报版本差异"]))
    ids=set(delta.security_id)
    sessions=calendar()
    days=list(sessions)
    anchors={month(d):sessions[n].isoformat() for d,n in zip(days,days[1:]) if d[:7]!=n[:7]}
    binding={str(f):p.digest(f) for f in (path,GP/"输入.json",CAL,Path(__file__))}
    commit(DEST/"输入.json",binding)
    old=pd.read_parquet(STORE/"财报版本.parquet")
    old=old[old.security_id.isin(ids) & (old.date<="2025-12-31")]
    new=extract(ids,days,sessions)
    for f in (old,new):
        check(f.ordinal.is_unique,"ordinal")
    changes=new.groupby(KEY).size().subtract(old.groupby(KEY).size(),fill_value=0)
    expected=delta.set_index(KEY)
    check(changes[changes!=0].astype(int).sort_index().equals((expected.api-expected.local).sort_index()),"diff")
    parts=[]
    for r in p.load(GP/"汇总.json")["months"]:
        data=pq.ParquetFile(pinned(r)).read().to_pandas()
        parts.append(data.loc[data.security_id.isin(ids)].copy())
    keys=pd.concat(parts,ignore_index=True)
    check(not keys.duplicated(["security_id","observation_date"]).any(),"keys")
    before=evaluate(old,keys,anchors)
    for col in before:
        observed=keys[col].apply(list) if col.endswith("ordinals") else keys[col]
        check(before[col].equals(observed),col)
    after=evaluate(new,keys,anchors)
    out=pd.concat([keys[["security_id","observation_date","cutoff_utc","release_state"]],
                   before.add_prefix("old_"),after.add_prefix("new_")],axis=1)
    out["impact"]="SAME"
    out.loc[(before.reason!=after.reason)|(before.route!=after.route),"impact"]="ROUTE_OR_REASON"
    out.loc[before.exact.fillna("")!=after.exact.fillna(""),"impact"]="CHANGED_VALUE"
    out.loc[before.exact.isna() & after.exact.notna(),"impact"]="NEW_VALUE"
    out.loc[before.exact.notna() & after.exact.isna(),"impact"]="LOST_VALUE"
    report=dict(binding=p.digest(DEST/"输入.json"),strict_known_at_proven=False,
                impact=out.impact.value_counts().to_dict(),
                by_id=out.groupby("security_id").impact.apply(lambda x:dict(x.value_counts())).unstack(fill_value=0).fillna(0).astype(int).to_dict("index"))
    for name,df in [("API财报行",new),("月末影响",out)]:
        report[name]=publish(DEST/(name+".parquet"),pa.Table.from_pandas(df,preserve_index=False))
    commit(DEST/"汇总.json",report)
    print(report["impact"])


if __name__=="__main__":
    p.require_external_output(DEST)
    DEST.mkdir(parents=True,exist_ok=True)
    with p.external_output_lock(DEST/"run.lock"):
        run()
