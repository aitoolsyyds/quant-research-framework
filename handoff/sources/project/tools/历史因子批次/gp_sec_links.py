"""Trace each numeric branch to candidate SEC disclosures; keep unknown notice scope."""
from pathlib import Path
import numpy as np
import pandas as pd
import pyarrow as pa
import pyarrow.parquet as pq
import 计划 as p
from gp_history import OUT as GP
from gp_sec_index import OUT as SEC,STORE
from month_scope import publish
from daily_scope import check,pinned
from roc_trial import commit

OUT=GP.parent/"SEC报期核对-v1"


def prepare():
    sec=p.load(SEC/"汇总.json")
    pins=p.load(STORE/"版本索引.json")["pins"]
    mapping=pd.read_parquet(pinned(sec["证券映射"]))[["security_id","cik"]]
    filings=pd.read_parquet(pinned(sec["申报索引"]))
    facts=pd.read_parquet(pinned(pins["财报版本"]))
    notices=pd.read_parquet(pinned(pins["可靠性通知"]))
    keys=[]
    for r in p.load(GP/"汇总.json")["months"]:
        df=pq.ParquetFile(pinned(r)).read(columns=["security_id","observation_date","cutoff_utc",
             "notice_review","route","annual_ordinals","quarter_ordinals","exact"]).to_pandas()
        df=df.loc[df.exact.notna()].copy()
        check(df.route.isin(["ARY","ARQ"]).all(),"branch")
        df["ordinal"]=df.annual_ordinals.where(df.route=="ARY",df.quarter_ordinals)
        check(df.ordinal.str.len().eq(np.where(df.route=="ARY",1,4)).all(),"arity")
        keys.append(df.drop(columns=["annual_ordinals","quarter_ordinals"]))
    k=pd.concat(keys,ignore_index=True)
    check(len(k)==210700 and k.notice_review.sum()==47982,"trial counts")
    return mapping,filings,facts,notices,k


def candidates(mapping,filings,facts,keys):
    links=keys[["ordinal","security_id","route"]].explode("ordinal")
    links["ordinal"]=links.ordinal.astype(int)
    subset=facts[facts.ordinal.isin(links.ordinal)].merge(mapping,on="security_id",validate="m:1")
    links=links.join(subset.set_index("ordinal")[["security_id","dimension","date","reportperiod","modeled_utc"]],
                     on="ordinal",rsuffix="_input",validate="m:1")
    check((links.security_id==links.security_id_input).all() and (links.route==links.dimension).all(),"identity")
    check((links.modeled_utc<=keys.cutoff_utc.loc[links.index]).all(),"model lookahead")
    allowed=filings[~filings.form.str.startswith("8-K")].copy()
    match=subset.merge(allowed,left_on=["cik","date","reportperiod"],right_on=["cik","filingDate","reportDate"])
    match=match[~((match.dimension=="ARY") & match.form.str.startswith("10-Q"))].copy()
    match["candidate_count"]=match.groupby("ordinal").ordinal.transform("size")
    unique=match[match.candidate_count==1].set_index("ordinal")
    links["count"]=links.ordinal.map(match.groupby("ordinal").size()).fillna(0).astype(int)
    links["time"]=links.ordinal.map(unique.accepted_utc)
    links["amendment"]=links.ordinal.map(unique.form).str.endswith("/A",na=False)
    links["late"]=links.time>pd.to_datetime(keys.cutoff_utc.loc[links.index],utc=True)
    g=links.groupby(level=0)
    keys["unmatched"]=g["count"].min()==0
    keys["ambiguous"]=g["count"].max()>1
    keys["latest_matched_acceptance"]=g.time.max()
    keys["late"]=g.late.any()
    keys["amendment"]=g.amendment.any()
    keys["complete_candidate"]=~(keys.unmatched|keys.ambiguous|keys.late) & g.time.count().eq(g.size())
    keys["first_input_filing"]=g.date.min()
    keys["last_input_filing"]=g.date.max()
    keys["first_input_period"]=g.reportperiod.min()
    keys["last_input_period"]=g.reportperiod.max()
    return match[["security_id","ordinal","cik","dimension","date","reportperiod","accessionNumber","form",
                  "accepted_utc","candidate_count"]],len(subset)


def notice_links(mapping,filings,notices,keys):
    n=notices.merge(mapping,on="security_id",validate="m:1")
    events=filings[filings.form.str.startswith("8-K")]
    evidence=n.merge(events,left_on=["cik","filing_date"],right_on=["cik","filingDate"],how="left")
    pairs=keys[["security_id","observation_date","cutoff_utc"]].reset_index().merge(evidence,on="security_id")
    pairs=pairs[pairs.filing_date<pairs.observation_date].copy()
    last=pairs.groupby("index").filing_date.max()
    check(set(last.index)==set(keys.index[keys.notice_review]),"notice clock differs")
    keys["last_notice"]=last
    keys["notice_timing"]="NONE"
    for condition,status in [(last<keys.loc[last.index,"first_input_filing"],"BEFORE_ALL_FILINGS"),
                             (last>=keys.loc[last.index,"first_input_filing"],"WITHIN_FILINGS"),
                             (last>keys.loc[last.index,"last_input_filing"],"AFTER_ALL_FILINGS")]:
        keys.loc[last.index[condition],"notice_timing"]=status
    pairs["matched"]=pairs.accessionNumber.notna() & (pairs.accepted_utc<=pd.to_datetime(pairs.cutoff_utc,utc=True))
    keys["all_notices_linked"]=pairs.groupby("index").matched.all().reindex(keys.index,fill_value=False)
    keys["review_scope"]="UNKNOWN"
    keys["release_state"]="HELD_CLOCK"
    return evidence


def run():
    binding={str(f):p.digest(f) for f in [Path(__file__),GP/"汇总.json",SEC/"汇总.json",STORE/"版本索引.json"]}
    commit(OUT/"输入.json",binding)
    mapping,filings,facts,notices,keys=prepare()
    matches,n=candidates(mapping,filings,facts,keys)
    evidence=notice_links(mapping,filings,notices,keys)
    report=dict(binding=p.digest(OUT/"输入.json"),source_rows=n,matched_ordinals=matches.ordinal.nunique(),
                timing=keys.notice_timing.value_counts().to_dict(),strict_known_at_proven=False,
                candidate_only=True,counts={k:int(keys[k].sum()) for k in
                ["complete_candidate","unmatched","ambiguous","late","amendment","all_notices_linked"]})
    print(report)
    for name,data in [("原报候选",matches),("通知候选",evidence),("逐月数值核对",keys)]:
        report[name]=publish(OUT/(name+".parquet"),pa.Table.from_pandas(data,preserve_index=False))
    commit(OUT/"汇总.json",report)


if __name__=="__main__":
    p.require_external_output(OUT)
    OUT.mkdir(parents=True,exist_ok=True)
    with p.external_output_lock(OUT/"run.lock"):
        run()
