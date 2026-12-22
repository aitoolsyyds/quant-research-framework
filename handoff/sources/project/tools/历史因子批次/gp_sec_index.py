"""SEC accession candidates for the historical GP/AT universe, not vendor arrival times."""
from pathlib import Path
from zipfile import ZipFile
import json
import pandas as pd
import pyarrow as pa
import 计划 as p
from gp_sources import STORE
from daily_scope import check,pinned
from month_scope import publish
from roc_trial import commit

OUT=STORE.parent/"SEC申报-v1"
RAW=Path("因子研究与量化选股/研究数据/纳斯达克免费数据获取_2026-11-30/raw").resolve()
BOOK=RAW/"submissions.zip"
KEYS=["accessionNumber","form","reportDate","filingDate","acceptanceDateTime","items","primaryDocument"]


def build():
    meta=p.load(Path(str(BOOK)+".meta.json"))
    check(p.digest(BOOK)==meta["sha256"],BOOK)
    master=Path(p.load(p.INTERFACE)["datasets"]["security_master"])
    check(p.digest(master)==p.load(STORE/"输入.json")["files"][str(master)],master)
    cohort=pinned(p.load(STORE/"版本索引.json")["pins"]["证券"])
    ids=pd.read_parquet(cohort).merge(pd.read_csv(master,dtype=str,keep_default_na=False,
        usecols=["security_id","current_company_cik_candidate"]),on="security_id",how="left",validate="1:1")
    ids=ids.rename(columns={"current_company_cik_candidate":"cik"})
    check(ids.cik.str.fullmatch(r"[0-9]{10}|").all(),"CIK")
    binding=dict(sha256={str(f):p.digest(f) for f in [master,cohort,Path(__file__)]},archive=str(BOOK),
                 archive_sha256=meta["sha256"],url=meta["url"],identity="CURRENT_CIK_CANDIDATE_ONLY")
    commit(OUT/"输入.json",binding)
    rows=[]
    missing=[]
    with ZipFile(BOOK) as z:
        for cik in sorted(set(ids.cik)-{""}):
            name=f"CIK{cik}.json"
            if name not in z.NameToInfo:
                missing.append(cik)
                continue
            main=json.loads(z.read(name))
            check(int(main["cik"])==int(cik),name)
            filings=main["filings"]
            sources=[(name,filings["recent"])]
            for block in filings["files"]:
                if block["filingTo"]>="2011-01-01" and block["filingFrom"]<="2025-12-31":
                    sources.append((block["name"],json.loads(z.read(block["name"]))))
            for member,group in sources:
                for i,values in enumerate(zip(*(group[k] for k in KEYS),strict=True)):
                    acc,form,period,filed,accepted,items,doc=values
                    if not "2011-01-01"<=filed<="2025-12-31":
                        continue
                    form_base=form.removesuffix("/A")
                    if form_base in ("10-K","10-Q","10-KT","10-QT","20-F","40-F","6-K") or (
                        form_base=="8-K" and "4.02" in items.replace(" ","").split(",")):
                        rows.append((cik,member,i,*values))
    df=pd.DataFrame(rows,columns=["cik","member","position",*KEYS])
    check(not df.duplicated(["cik","accessionNumber"]).any(),"duplicate accession")
    df["accepted_utc"]=pd.to_datetime(df.acceptanceDateTime,utc=True,format="ISO8601",errors="coerce")
    df.loc[~df.acceptanceDateTime.str.contains(r"(?:Z|[+-]\d\d:\d\d)$"),"accepted_utc"]=pd.NaT
    ids["archive_present"]=ids.cik.ne("") & ~ids.cik.isin(missing)
    report=dict(binding=p.digest(OUT/"输入.json"),missing=missing,forms=df.form.value_counts().to_dict(),
                missing_clock=int(df.accepted_utc.isna().sum()),candidate_only=True)
    for name,data in [("证券映射",ids),("申报索引",df)]:
        report[name]=publish(OUT/(name+".parquet"),pa.Table.from_pandas(data,preserve_index=False))
    commit(OUT/"汇总.json",report)
    print(len(ids),len(df),len(missing),report["missing_clock"],report["forms"])


if __name__=="__main__":
    p.require_external_output(OUT)
    OUT.mkdir(parents=True,exist_ok=True)
    with p.external_output_lock(OUT/"run.lock"):
        build()
