"""Prepare scoped source corrections separately from provider data and official outputs."""
from pathlib import Path
import json
import re
from urllib.request import urlopen,Request
from zipfile import ZipFile
import pandas as pd
import pyarrow as pa
from bs4 import BeautifulSoup
import 计划 as p
from gp_sec_index import RAW,STORE
from gp_history import OUT as GP
from daily_scope import check,pinned
from month_scope import publish
from roc_trial import commit

OUT=STORE.parent/"差异更正-v1"
ACC="0001104659-24-070069"
URL="https://www.sec.gov/Archives/edgar/data/2016221/000110465924070069/tm2411016-6_s1a.htm"


def run():
    root=GP.parent/"财报快照影响-v1"
    meta=p.load(root/"旧代码复核.json")
    df=pd.read_parquet(pinned(meta["旧代码财报逐行对照"]))
    diff=df[df.assets_api!=df.assets_old]
    check(len(diff)==1,"different scope")
    r=diff.iloc[0]
    check((r.original,r.ticker,r.reportperiod,r.date,r.assets_old,r.assets_api)==
          ("MACI","EVRL","2024-03-31","2024-06-10","56435","56435000"),"wrong vintage")
    book=RAW/"submissions.zip"
    check(p.digest(book)==p.load(Path(str(book)+".meta.json"))["sha256"],book)
    with ZipFile(book) as z:
        recent=json.loads(z.read("CIK0002016221.json"))["filings"]["recent"]
    i=recent["accessionNumber"].index(ACC)
    check(recent["filingDate"][i]==r.date and recent["form"][i]=="S-1/A" and
          URL.endswith("/"+recent["primaryDocument"][i]),ACC)
    path=OUT/(ACC+".html")
    if path.exists():
        raw=path.read_bytes()
    else:
        with urlopen(Request(URL,headers={"User-Agent":"Quant research contact contact.invalid"}),timeout=25) as resp:
            check(resp.status==200 and resp.geturl()==URL,URL)
            raw=resp.read()
    doc=BeautifulSoup(raw,"html.parser")
    tables=[" ".join(t.get_text(" ",strip=True).replace("\u200b","").split()) for t in doc.find_all("table")]
    target=[t for t in tables if "Deferred offering costs" in t and "Total Assets" in t and "Total Liabilities and Shareholder" in t]
    check(any(re.search(r"Total Assets\s*\$\s*56,435(?!,)",t) for t in target),"balance sheet")
    check(any("March 31, 2024" in t and "Actual" in t and "Total assets" in t and "56,435" in t for t in tables),"summary")
    if not path.exists():
        p.require_external_output(path)
        with p.TemporaryDirectory(dir=OUT) as tmp:
            draft=Path(tmp)/path.name
            draft.write_bytes(raw)
            check(draft.read_bytes()==raw,"write")
            draft.rename(path)
    late=p.load(GP.parent/"时点差异隔离-v1/汇总.json")
    held=pd.read_parquet(pinned(late["晚到隔离"]))
    check(len(held)==3 and held.late.all(),"late")
    value=dict(security_id=r.security_id,original_ticker=r.original,reportperiod=r.reportperiod,
        dimension=r.dimension,filing_date=r.date,field="assets",unit="USD",source_sha256=meta["api"],
        ordinal=int(r.ordinal_api),expected_value=int(r.assets_api),correct_value=int(r.assets_old),
        accession=ACC,accepted_utc=recent["acceptanceDateTime"][i],url=URL,sha256=p.digest(path),
        state="VERIFIED_DOCUMENT_ONLY",strict_known_at_proven=False)
    report=dict(code=p.digest(Path(__file__)),source=meta["source"],original_sha256=p.digest(path),
        correction=publish(OUT/"原表金额更正.parquet",pa.Table.from_pylist([value])),
        held=publish(OUT/"晚到禁用.parquet",pa.Table.from_pandas(held[["security_id","observation_date",
             "cutoff_utc","accessionNumber","accepted_utc","state","reason"]],preserve_index=False)))
    commit(OUT/"更正索引.json",report)
    print(report)


if __name__=="__main__":
    p.require_external_output(OUT)
    OUT.mkdir(parents=True,exist_ok=True)
    with p.external_output_lock(OUT/"run.lock"):
        run()
