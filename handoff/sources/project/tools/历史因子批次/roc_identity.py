"""Separate historical quote repair candidates from instrument and timing uncertainty."""
from collections import Counter
import csv
import gzip
from pathlib import Path
import numpy as np
import pandas as pd
import pyarrow as pa
import pyarrow.parquet as pq
import 计划 as plan
from daily_scope import check, pinned
from roc_trial import commit
from roc_history import OUT as ORIGINAL

API = plan.LIBRARY / "公共输入/Sharadar-API核对/20261212"
OUT = ORIGINAL.parent / "证券身份复核-v1"
KEY = ["security_id","observation_date"]


def publish(name, frame):
    dest = OUT / name
    plan.require_external_output(dest)
    table = pa.Table.from_pandas(frame.reset_index(drop=True),preserve_index=False)
    if not dest.exists():
        with plan.TemporaryDirectory(dir=OUT) as temp:
            tmp = Path(temp) / name
            pq.write_table(table, tmp, compression="zstd")
            check(pq.read_table(tmp).equals(table), name)
            tmp.rename(dest)
    check(pq.read_table(dest).equals(table), name)
    return plan.digest(dest)


def run():
    plan.verify_plan_files()
    api = plan.load(API / "API全历史核对.json")
    proof = plan.load(API / "旧包与API端点对照.json")
    for name, sha in api["sha256"].items():
        check(plan.digest(API/name) == sha, name)
    summary = ORIGINAL / "汇总.json"
    check(plan.digest(summary) == api["roc_summary_sha256"], summary)
    gap_path = API / "ROC缺口逐条核对.parquet"
    fix_path = API / "可补端点对照.parquet"
    check(plan.digest(gap_path) == api["result_sha256"] and plan.digest(fix_path) == proof["file_sha"], "gap inputs")
    sources = plan.load(plan.PLAN / "公共输入候选索引.json")
    cal = Path(sources["calendar"]["path"])
    with gzip.open(cal, "rt") as stream:
        days = [r["session_date"] for r in csv.DictReader(stream)]
    next_day = dict(zip(days,days[1:]))
    lag_day = dict(zip(days[10:],days))
    actions = pd.read_csv(API/"actions.zip",dtype=str,keep_default_na=False)
    ids = pd.read_csv(API/"tickers.zip",dtype=str,keep_default_na=False)
    ids = ids[ids.table=="stocks"].copy()
    check(ids.permaticker.is_unique and ids.ticker.is_unique, "identity")
    ids["security_id"] = "SHARADAR:" + ids.permaticker
    sep = actions[(actions.action=="spacunitseparation") & (actions.date<="2026-01-02")]
    sep = sep.merge(ids[["ticker","security_id"]],on="ticker",how="left",validate="m:1")
    check(sep.security_id.notna().all(),"separation symbols")
    transitions = sep.groupby("security_id").date.agg(["min","max","size"])
    audit = dict(quote_version=api["sha256"], calendar=plan.digest(cal), code=plan.digest(Path(__file__)),
                 source=api["roc_summary_sha256"], gaps=api["result_sha256"], repair=proof["file_sha"],
                 status="RESEARCH_ONLY", strict_known_at_proven=False)
    commit(OUT/"输入.json",audit)
    gaps=pd.read_parquet(gap_path)
    candidates=pd.read_parquet(fix_path)
    check(not gaps.duplicated(KEY).any() and not candidates.duplicated(KEY).any(),"unique")
    check((gaps.observation_date.map(lag_day)==gaps.lag_day).all(),"ten sessions")
    for new, old in [("VESI","BKHA"),("EVRL","MACI")]:
        changes=actions[(actions.ticker==new)&(actions.action=="tickerchangefrom")&(actions.contraticker==old)]
        starts=actions[(actions.ticker==new)&(actions.action=="tickerchangeto")&(actions.contraticker==old)]
        check(len(changes)==len(starts)==1 and changes.date.iloc[0]>"2025-12-31",new)
        check(starts.date.iloc[0]==sep.loc[sep.ticker==new,"date"].item(),old)
    check((candidates.api_ticker==candidates.security_id.map(ids.set_index("security_id").ticker)).all(),"ids")
    check((candidates.new_lag.astype(float)>0).all() and (candidates.new_current.astype(float)>0).all(),"prices")
    calc=(candidates.new_current.astype(float)/candidates.new_lag.astype(float)-1)*100
    check(np.allclose(calc,candidates.model_roc_pct,rtol=1e-12,atol=1e-10),"ROC bridge")
    gaps=gaps.merge(candidates[KEY+["model_roc_pct","match_lag","match_current"]],on=KEY,how="left",validate="1:1")
    check((gaps.model_roc_pct.notna()==gaps.resolved).all(),"repair scope")
    gaps["decision_session"]=gaps.observation_date.map(next_day)
    gaps["split_date"]=gaps.security_id.map(transitions["max"])
    early=gaps.observation_date<gaps.api_firstpricedate
    check((gaps.loc[early,"decision_session"]==gaps.loc[early,"api_firstpricedate"]).all(),"first quote")
    gaps["review"]=np.select([gaps.api_ticker.isna(),early,gaps.lag_day<gaps.api_firstpricedate,
        gaps.lag_day<gaps.split_date,gaps.resolved],["ID_UNRESOLVED","FIRST_QUOTE_NEXT_SESSION",
        "BEFORE_FIRST_QUOTE","PRE_SEPARATION_ENDPOINT","RESEARCH_REPAIR"],default="UNCLASSIFIED")
    check(not gaps.review.eq("UNCLASSIFIED").any(),"gap classification")
    gaps["research_value"]=gaps.model_roc_pct.where(gaps.review=="RESEARCH_REPAIR")
    gaps["release_state"]="HELD_CLOCK"
    gaps["former_symbol"]=gaps.api_ticker.map({"EVRL":"MACI","VESI":"BKHA"})
    gaps["lag_before_separation"]=gaps.lag_day<gaps.split_date
    counts=Counter()
    flagged=[]
    missing=[]
    for r in plan.load(summary)["months"]:
        t=pq.read_table(pinned(r),columns=KEY+["lag_day","numerical_status","modeled_roc_pct"]).to_pandas()
        counts.update(t.numerical_status)
        missing.append(t.loc[t.modeled_roc_pct.isna(),KEY+["lag_day"]])
        valid=t.loc[t.modeled_roc_pct.notna()].copy()
        valid["separation"]=valid.security_id.map(transitions["max"])
        subset=valid.loc[valid.lag_day<valid.separation].copy()
        subset["event_count"]=subset.security_id.map(transitions["size"])
        subset["reason"]=np.where(subset.event_count>1,"MULTIPLE_SEPARATIONS",
                                np.where(subset.observation_date<subset.separation,"BOTH_BEFORE","CROSS_SEPARATION"))
        flagged.append(subset)
    all_missing=pd.concat(missing,ignore_index=True)
    check(len(all_missing)==len(gaps)==len(gaps.merge(all_missing,on=KEY+["lag_day"],validate="1:1")),"all gaps")
    flagged=pd.concat(flagged,ignore_index=True)
    check(not flagged.duplicated(KEY).any(),"repeat flagged")
    result=dict(gap_reasons=gaps.review.value_counts().to_dict(),
                repairs=gaps.loc[gaps.research_value.notna(),"api_ticker"].value_counts().to_dict(),
                suspect_existing=flagged.reason.value_counts().to_dict(), affected_securities=flagged.security_id.nunique(),
                base=dict(counts), gap_hash=publish("缺口复核.parquet",gaps),
                suspect_hash=publish("拆分边界待核.parquet",flagged), strict_known_at_proven=False)
    commit(OUT/"复核回执.json",result)
    print(result)


if __name__=="__main__":
    plan.require_external_output(OUT)
    OUT.mkdir(parents=True,exist_ok=True)
    with plan.external_output_lock(OUT/"review.lock"):
        run()

