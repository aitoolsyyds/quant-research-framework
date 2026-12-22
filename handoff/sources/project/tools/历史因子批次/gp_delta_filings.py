"""Check the SPDC removal and NLST additions against original-accession USD facts."""
from datetime import date,timedelta
from pathlib import Path
from zipfile import ZipFile
import json
import pandas as pd
import pyarrow as pa
import 计划 as p
from daily_scope import check,pinned
from gp_api_check import OUT as API
from gp_sec_index import RAW,OUT as SEC
from gp_corrections import OUT as ROOT
from month_scope import publish
from roc_trial import commit

OUT=ROOT/"原报补缺"
TAGS={"assets":["Assets"],"gp":["GrossProfit"],
      "revenue":["RevenueFromContractWithCustomerIncludingAssessedTax","RevenueFromContractWithCustomerExcludingAssessedTax",
                 "SalesRevenueNet","SalesRevenueGoodsNet","Revenues"],
      "cor":["CostOfGoodsAndServicesSold","CostOfGoodsSold","CostOfRevenue"]}


def values(facts,field,filing,span):
    found=[]
    for tag in TAGS[field]:
        for item in facts.get(tag,{}).get("units",{}).get("USD",[]):
            if item["accn"]!=filing.accessionNumber or item["end"]!=filing.reportDate or item["filed"]!=filing.filingDate:
                continue
            if field!="assets":
                days=(date.fromisoformat(item["end"])-date.fromisoformat(item["start"])).days+1
                if not span[0]<=days<=span[1]:
                    continue
            found.append((tag,item.get("start",""),int(item["val"])))
    if len({(start,v) for _,start,v in found})==1:
        return found[0]


def evidence(facts,field,filing,quarter,prior):
    cap=(70,112) if quarter else (345,390)
    direct=values(facts,field,filing,cap)
    if direct:
        return direct[2],direct[0],direct[1],""
    if quarter and field!="assets" and filing.form=="10-K" and prior is not None:
        year=values(facts,field,filing,(345,390))
        ytd=values(facts,field,prior,(245,296))
        if year and ytd and year[:2]==ytd[:2] and prior.accepted_utc<filing.accepted_utc:
            start=(date.fromisoformat(prior.reportDate)+timedelta(days=1))
            if 70<=(date.fromisoformat(filing.reportDate)-start).days+1<=112:
                return year[2]-ytd[2],year[0],start.isoformat(),prior.accessionNumber
    return None,"","",""


def run():
    archive=RAW/"companyfacts.zip"
    check(p.digest(archive)==p.load(Path(str(archive)+".meta.json"))["sha256"],archive)
    sec=p.load(SEC/"汇总.json")
    filings=pd.read_parquet(pinned(sec["申报索引"]))
    ids=pd.read_parquet(pinned(sec["证券映射"]))
    diff=pd.read_parquet(pinned(p.load(API/"财报全历史对照.json")["财报版本差异"]))
    m=diff.merge(ids,on="security_id",validate="m:1")
    group=m[m.ticker.isin(["SPDC","NLST"]) & (m.date>="2015-01-01")]
    check(len(group)==37,"delta scope")
    rows=[]
    with ZipFile(archive) as z:
        for cik,df in group.groupby("cik"):
            facts=json.loads(z.read("CIK"+cik+".json"))["facts"]["us-gaap"]
            reports=filings[(filings.cik==cik)&filings.form.isin(["10-K","10-Q"])]
            for r in df.sort_values("date").itertuples():
                match=reports[(reports.reportDate==r.reportperiod)&(reports.filingDate==r.date)]
                record=dict(ticker=r.ticker,security_id=r.security_id,cik=cik,dimension=r.dimension,
                            reportperiod=r.reportperiod,filing_date=r.date,action="RETAIN_LOCAL" if r.local else "API_ADDITION",
                            release=False)
                if len(match)!=1:
                    rows.append(dict(**record,state="UNRESOLVED_ACCESSION"))
                    continue
                filing=match.iloc[0]
                prev=reports[(reports.form=="10-Q") & (reports.reportDate<r.reportperiod) &
                             (reports.accepted_utc<filing.accepted_utc)].sort_values("reportDate")
                prior=None if prev.empty else prev.iloc[-1]
                record.update(accession=filing.accessionNumber,accepted_utc=filing.accepted_utc,
                              url=f"https://www.sec.gov/Archives/edgar/data/{int(cik)}/{filing.accessionNumber.replace('-','')}/{filing.primaryDocument}")
                ok=True
                starts=set()
                for field in TAGS:
                    amount,tag,start,dependency=evidence(facts,field,filing,r.dimension=="ARQ",prior)
                    record[field]=int(getattr(r,field))
                    record[field+"_sec"]=amount
                    record[field+"_tag"]=tag
                    record[field+"_prior"]=dependency
                    if start:
                        starts.add(start)
                    ok &= amount==record[field]
                record["start"]="|".join(sorted(starts))
                ok &= len(starts)==1 and record["revenue"]-record["cor"]==record["gp"]
                rows.append(dict(**record,state="MATCHED_USD_FIELDS" if ok else "REVIEW"))
    table=pd.DataFrame(rows)
    for field in TAGS:
        table[field+"_sec"]=table[field+"_sec"].astype("Int64")
    print(table.groupby(["ticker","state"]).size())
    print(table[table.state!="MATCHED_USD_FIELDS"][["ticker","reportperiod","dimension","state"]].head(10))
    result=dict(sources={str(f):p.digest(f) for f in [archive,SEC/"汇总.json",API/"财报全历史对照.json",Path(__file__)]},
                counts=table.state.value_counts().to_dict(),strict_known_at_proven=False,
                rows=publish(OUT/"逐字段原报核对.parquet",pa.Table.from_pandas(table,preserve_index=False)))
    commit(OUT/"汇总.json",result)


if __name__=="__main__":
    p.require_external_output(OUT)
    OUT.mkdir(parents=True,exist_ok=True)
    with p.external_output_lock(OUT/"run.lock"):
        run()
