"""Read the filings closest to first unit trading for recurrent risk histories."""
import json
import re
from pathlib import Path
from zipfile import ZipFile
import pandas as pd
from bs4 import BeautifulSoup
from urllib.request import Request,urlopen
from time import sleep
from gp_sec_index import RAW
from unit_windows import OUT as INDEX
from daily_scope import check,pinned
from roc_trial import commit
import 计划 as p

OUT=INDEX/"SEC原报"


def fetch(url,acc):
    path=OUT/(acc+".html")
    p.require_external_output(path)
    if not path.exists():
        sleep(.45)
        with urlopen(Request(url,headers={"User-Agent":"Quant research contact contact.invalid"}),timeout=30) as r:
            check(r.status==200 and r.geturl()==url,url)
            data=r.read()
        check(len(data)>1000 and b"undeclared automated" not in data.lower(),acc)
        with p.TemporaryDirectory(dir=OUT) as tmp:
            draft=Path(tmp)/path.name
            draft.write_bytes(data)
            draft.rename(path)
    return path


def body(path):
    return " ".join(BeautifulSoup(path.read_bytes(),"html.parser").get_text(" ",strip=True).split())


def run():
    meta=p.load(INDEX/"汇总.json")
    flagged=pd.read_parquet(pinned(meta["窗口待核"]))
    ids=set(flagged[flagged.numeric & ((flagged.source=="TALIB::NATR")|(flagged.kind=="MULTIPLE_EVENTS"))].security_id)
    path=Path(p.load(p.PLAN/"公共输入候选索引.json")["security"]["path"])
    master=pd.read_csv(path,dtype=str,keep_default_na=False)
    book=RAW/"submissions.zip"
    check(p.digest(book)==p.load(Path(str(book)+".meta.json"))["sha256"],book)
    records=[]
    with ZipFile(book) as z:
        for r in master[master.security_id.isin(ids)].itertuples():
            cik=r.current_company_cik_candidate
            filings=json.loads(z.read("CIK"+cik+".json"))["filings"]
            groups=[filings["recent"]]+[json.loads(z.read(f["name"])) for f in filings["files"]
                     if f["filingTo"]>=r.firstpricedate and f["filingFrom"][:4]<=str(int(r.firstpricedate[:4])+1)]
            for a in groups:
                for i,form in enumerate(a["form"]):
                    filed=a["filingDate"][i]
                    offset=(pd.Timestamp(filed)-pd.Timestamp(r.firstpricedate)).days
                    if not ((form=="8-K" and 15<=offset<=95) or (form=="10-K" and 0<offset<=205)):
                        continue
                    acc=a["accessionNumber"][i]
                    url=f"https://www.sec.gov/Archives/edgar/data/{int(cik)}/{acc.replace('-','')}/{a['primaryDocument'][i]}"
                    f=fetch(url,acc)
                    text=body(f)
                    snippets=[text[max(0,m.start()-65):m.end()+105] for m in re.finditer(
                        r"separat(?:ely|e) trad\w*|trad\w* separat\w*|individual trad\w*|separat\w* list\w*",text,re.I)]
                    print(r.ticker,acc,filed,len(snippets),snippets[:1])
                    records.append(dict(security_id=r.security_id,ticker=r.ticker,cik=cik,acc=acc,form=form,
                        accepted=a["acceptanceDateTime"][i],path=str(f),sha256=p.digest(f),url=url))
    commit(OUT/"候选申报.json",dict(records=records,source=p.digest(book),ids=p.digest(path),
            missing=sorted(ids-{r["security_id"] for r in records})))
    

if __name__=="__main__":
    p.require_external_output(OUT)
    OUT.mkdir(parents=True,exist_ok=True)
    with p.external_output_lock(OUT/"run.lock"):
        run()
