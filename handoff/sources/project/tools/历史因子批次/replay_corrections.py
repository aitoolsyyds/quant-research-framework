"""Replay source changes on frozen MVP keys without publishing trading signals."""
from pathlib import Path
from collections import Counter
from decimal import Decimal
import pandas as pd
import pyarrow as pa
import pyarrow.parquet as pq
from current_sources import Sources,CURRENT
from corrected_inputs import OUT as INPUT,ZIP,GP,KEY
from gp_snapshot_impact import evaluate,month
from gp_sources import STORE
from roc_history import OUT as ROC
from month_scope import publish,calendar
from daily_scope import check,pinned
from roc_trial import commit
import 计划 as p

G=GP.parent/"更正重放-20261212-v1"
R=ROC.parent/"更正重放-20261212-v1"


def financial(reader):
    ids=set(pd.read_parquet(pinned(reader.meta["files"]["财报更正与补入.parquet"])).security_id)
    ids.update(reader.held.security_id)
    ids.add("SHARADAR:124503")
    rows=[]
    for record in p.load(GP/"汇总.json")["months"]:
        df=pq.ParquetFile(pinned(record)).read().to_pandas()
        rows.append(df[df.security_id.isin(ids)])
    keys=pd.concat(rows,ignore_index=True)
    check(not keys.duplicated(["security_id","observation_date"]).any(),"duplicate keys")
    old=pd.read_parquet(pinned(p.load(STORE/"版本索引.json")["pins"]["财报版本"]))
    old=old[old.security_id.isin(ids)]
    sessions=calendar()
    days=list(sessions)
    anchors={month(d):sessions[n].isoformat() for d,n in zip(days,days[1:]) if d[:7]!=n[:7]}
    original=evaluate(old,keys,anchors)
    for col in ["exact","reason","route"]:
        check(original[col].equals(keys[col]),col)
    out=keys[["security_id","observation_date","cutoff_utc","source_id","component","formula_version","release_state"]].copy()
    out["old_value"]=keys.exact
    out["old_reason"]=keys.reason
    changed=[]
    for sid,group in keys.groupby("security_id"):
        # Fetch the filtered view on each cutoff to enforce source restrictions.
        all_rows=reader.financial(sid)
        scope=all_rows[all_rows.source_version=="api_20261212"]
        mapping={int(r.ordinal):r.source_version for r in all_rows.itertuples()}
        check(len(mapping)==len(all_rows),"mixed source locator collision")
        for idx,k in group.iterrows():
            available=reader.financial(sid,k.cutoff_utc)
            if available.empty:
                chosen=dict(exact=None,reason="NO_VISIBLE_INPUT",route=None,annual_ordinals=[],quarter_ordinals=[])
            else:
                chosen=evaluate(available.sort_values(["dimension","reportperiod","date","ordinal"]),
                                keys.loc[[idx]],anchors).iloc[0].to_dict()
            annual,quarter=chosen["annual_ordinals"],chosen["quarter_ordinals"]
            late=reader.held[(reader.held.security_id==sid)&(reader.held.observation_date==k.observation_date)]
            if len(late):
                check(3166491 not in quarter,"late report used")
                chosen["exact"]=None
                chosen["reason"]="ACCESSION_ACCEPTED_AFTER_CUTOFF"
            changed.append(dict(index=idx,new_value=chosen["exact"],new_reason=chosen["reason"],
                route=chosen["route"],annual=[mapping[x]+"/"+str(x) for x in annual],
                quarters=[mapping[x]+"/"+str(x) for x in quarter]))
    out=out.join(pd.DataFrame(changed).set_index("index"),validate="1:1")
    out["impact"]="SAME_VALUE"
    out.loc[out.new_value.fillna("")!=out.old_value.fillna(""),"impact"]="VALUE_CHANGED"
    out.loc[out.old_value.isna() & out.new_value.notna(),"impact"]="ADDED"
    out.loc[out.old_value.notna() & out.new_value.isna(),"impact"]="HELD"
    check(len(out[out.impact=="HELD"])==3,"unexpected lost values")
    print(out.groupby(["security_id","impact"]).size())
    return publish(G/"财报重放.parquet",pa.Table.from_pandas(out,preserve_index=False))


def roc(reader):
    matches=[]
    for record in p.load(ROC/"汇总.json")["months"]:
        if Path(record["path"]).stem!="2025-09":
            continue
        data=pq.ParquetFile(pinned(record)).read().to_pandas()
        matches.append(data[(data.security_id=="SHARADAR:645208") & (data.lag_day=="2025-09-11")])
    t=pd.concat(matches,ignore_index=True)
    check(len(t)==1 and t.modeled_roc_pct.isna().all(),"expected missing endpoint")
    k=t.iloc[0]
    days=list(calendar())
    check(days.index(k.observation_date)-days.index(k.lag_day)==10,"sessions")
    start=reader.close_usd(k.security_id,k.lag_day)[0]
    end=reader.close_usd(k.security_id,k.observation_date)[0]
    value=(end/start-1)*100
    check(abs(float(value)-(float(end)-float(start))/float(start)*100)<1e-10,"ROC")
    t["corrected_lag_close"]=float(start)
    t["corrected_roc_pct"]=float(value)
    t["source_version"]=reader.meta["version"]
    check(t.release_state.eq("HELD_CLOCK").all(),"clock")
    print("ROC",value)
    return publish(R/"行情重放.parquet",pa.Table.from_pandas(t,preserve_index=False))


def run():
    proof=p.load(INPUT/"Drive读回.json")
    check(proof["current"]==p.digest(CURRENT) and proof["metadata"]["sha256_checksum"]==p.digest(INPUT/ZIP),"sync")
    reader=Sources()
    pins={str(f):p.digest(f) for f in [CURRENT,INPUT/"Drive读回.json",Path(__file__),Path(__file__).with_name("current_sources.py"),
        Path(__file__).with_name("gp_snapshot_impact.py"),GP/"汇总.json",ROC/"汇总.json"]}
    for target,method in [(R,roc),(G,financial)]:
        p.require_external_output(target)
        target.mkdir(parents=True,exist_ok=True)
        with p.external_output_lock(target/"run.lock"):
            commit(target/"输入.json",pins)
            result=method(reader)
            commit(target/"重放结果.json",dict(result=result,inputs=p.digest(target/"输入.json"),release=False))


if __name__=="__main__":
    run()
