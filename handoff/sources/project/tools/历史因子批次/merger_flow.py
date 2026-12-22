"""Check whether financial flows began before the merger despite a post-merger end date."""
from collections import defaultdict
from datetime import date
from pathlib import Path
from zipfile import ZipFile
import json
import pandas as pd
import pyarrow as pa
import 计划 as p
from gp_sec_index import RAW
from gp_sec_links import OUT as LINKS
from gp_delta_filings import TAGS
from merger_windows import OUT,SID,STORE,XELA,body
from month_scope import publish
from daily_scope import check,pinned
from roc_trial import commit


def run():
    archive=RAW/"companyfacts.zip"
    check(p.digest(archive)==p.load(Path(str(archive)+".meta.json"))["sha256"],archive)
    amendment=OUT/"0001047469-18-002690.html"
    original=pinned(p.load(XELA/"原件.json")["docs"]["0001047469-18-001782"])
    notice=body(amendment)
    check("does not change any of the financial statements contained herein" in notice and
          "Form 10-K filed on March 16, 2018" in notice and "Revenue $ 1,152,324" in notice and
          "Cost of revenue (exclusive of depreciation and amortization) 829,143" in notice,"amendment")
    files=[archive,amendment,original,OUT/"汇总.json",LINKS/"汇总.json",STORE/"版本索引.json",Path(__file__)]
    commit(OUT/"流量输入-v2.json",{str(f):p.digest(f) for f in files})
    events=pd.read_parquet(pinned(p.load(OUT/"汇总.json")["事件"])).set_index("security_id").boundary
    src=p.load(LINKS/"汇总.json")
    keys=pd.read_parquet(pinned(src["逐月数值核对"]))
    keys["boundary"]=keys.security_id.map(events)
    keys=keys[keys.security_id.isin(events.index)&(keys.observation_date>=keys.boundary.fillna("9999"))].copy()
    keys["first"]=keys.ordinal.str[0]
    keys["state"]="PREVIOUS_REPORT_END"
    post=keys.first_input_period>=keys.boundary
    keys.loc[post,"state"]="POST_END_UNRESOLVED"
    facts=pd.read_parquet(pinned(p.load(STORE/"版本索引.json")["pins"]["财报版本"])).set_index("ordinal")
    check(keys["first"].map(facts.reportperiod).eq(keys.first_input_period).all(),"first period order")
    match=pd.read_parquet(pinned(src["原报候选"]))
    match=match[match.ordinal.isin(keys.loc[post,"first"]) & match.candidate_count.eq(1)]
    records=[]
    tags={"gp":TAGS["gp"],"revenue":TAGS["revenue"],
          "cor":TAGS["cor"]+["CostOfServicesExcludingDepreciationDepletionAndAmortization"]}
    with ZipFile(archive) as z:
        for cik,group in match.groupby("cik"):
            name="CIK"+cik+".json"
            if name not in z.NameToInfo:
                continue
            d=json.loads(z.read(name))["facts"].get("us-gaap",{})
            found=defaultdict(list)
            for concept,names in tags.items():
                for tag in names:
                    for v in d.get(tag,{}).get("units",{}).get("USD",[]):
                        if v.get("start"):
                            found[v["accn"],v["filed"],v["end"]].append((concept,tag,v["start"],str(v["val"])))
            for r in group.itertuples():
                row=facts.loc[r.ordinal]
                if row.currency!="USD":
                    continue
                startmap=defaultdict(dict)
                source_acc,source_date=r.accessionNumber,r.date
                if source_acc=="0001047469-18-002690" and r.dimension=="ARY":
                    check(r.security_id==SID and r.reportperiod=="2017-12-31" and
                          row.revenue=="1152324000" and row.cor=="829143000","amended fields")
                    source_acc,source_date="0001047469-18-001782","2018-03-16"
                for concept,tag,start,amount in found[source_acc,source_date,r.reportperiod]:
                    length=(date.fromisoformat(r.reportperiod)-date.fromisoformat(start)).days+1
                    lo,hi=(345,390) if r.dimension=="ARY" else (70,112)
                    if lo<=length<=hi and amount==row[concept]:
                        startmap[start][concept]=tag
                valid=[s for s,c in startmap.items() if "gp" in c or
                       ("revenue" in c and "cor" in c and row.gp and int(row.revenue)-int(row.cor)==int(row.gp))]
                if len(valid)==1:
                    s=valid[0]
                    records.append(dict(first=r.ordinal,flow_start=s,accession=r.accessionNumber,fact_accession=source_acc,
                        accepted=r.accepted_utc,fields=json.dumps(startmap[s],sort_keys=True)))
    result=keys.merge(pd.DataFrame(records),how="left",on="first",validate="m:1")
    supported=result.flow_start.notna() & (result.accepted<=pd.to_datetime(result.cutoff_utc,utc=True))
    result.loc[supported,"state"]="POST_START_MATCH"
    result.loc[supported&(result.flow_start.fillna("9999")<result.boundary),"state"]="FLOW_CROSS"
    check(result.state.eq("PREVIOUS_REPORT_END").sum()==2119,"prior population")
    x=result[(result.security_id==SID)&(result.observation_date=="2018-05-31")]
    check(len(x)==1 and x.state.item()=="FLOW_CROSS","XELA annual")
    print(result.state.value_counts(),x[["first","accession","flow_start"]])
    columns=["security_id","observation_date","boundary","first","first_input_period","last_input_period",
             "flow_start","accession","fact_accession","accepted","fields","state","release_state"]
    report=dict(inputs=p.digest(OUT/"流量输入-v2.json"),counts=result.state.value_counts().to_dict(),
                strict_known_at_proven=False,rows=publish(OUT/"财报合并流量.parquet",
                    pa.Table.from_pandas(result[columns],preserve_index=False)))
    commit(OUT/"流量结果.json",report)


if __name__=="__main__":
    p.require_external_output(OUT)
    with p.external_output_lock(OUT/"run.lock"):
        run()
