"""Archive primary unit separation announcements for the three flagged SEC issuers."""
import json
import re
from pathlib import Path
from zipfile import ZipFile
from urllib.request import Request,urlopen
from urllib.parse import urljoin
from time import sleep
from bs4 import BeautifulSoup
from gp_sec_index import RAW
from current_sources import BASE
from daily_scope import check
from roc_trial import commit
import 计划 as p

OUT=BASE/"证券沿革-v1"
EVENTS=[("BKHA","0002000775","0001829126-25-000801"),
        ("MACI","0002016221","0001104659-24-079240"),
        ("AHPA","0001846253","0001104659-21-119820")]


def archive(url):
    name=url.split("/")[-1]
    path=OUT/name
    p.require_external_output(path)
    if not path.exists():
        sleep(.4)
        with urlopen(Request(url,headers={"User-Agent":"Quant research contact contact.invalid"}),timeout=25) as r:
            check(r.geturl()==url and r.status==200,url)
            data=r.read()
        check(len(data)>1000 and b"undeclared automated" not in data.lower(),url)
        with p.TemporaryDirectory(dir=OUT) as tmp:
            f=Path(tmp)/name
            f.write_bytes(data)
            f.rename(path)
    return BeautifulSoup(path.read_bytes(),"html.parser"),dict(path=str(path),sha256=p.digest(path),url=url)


def run():
    book=RAW/"submissions.zip"
    check(p.digest(book)==p.load(Path(str(book)+".meta.json"))["sha256"],book)
    records={}
    with ZipFile(book) as z:
        for ticker,cik,acc in EVENTS:
            a=json.loads(z.read("CIK"+cik+".json"))["filings"]["recent"]
            i=a["accessionNumber"].index(acc)
            check(a["form"][i]==("10-K" if ticker=="BKHA" else "8-K"),acc)
            url=f"https://www.sec.gov/Archives/edgar/data/{int(cik)}/{acc.replace('-','')}/{a['primaryDocument'][i]}"
            doc,ref=archive(url)
            records[ticker]=dict(cik=cik,accession=acc,accepted=a["acceptanceDateTime"][i],filing=ref)
            body=" ".join(doc.get_text(" ",strip=True).split())
            marker={"BKHA":"May 13, 2024","MACI":"July 17, 2024","AHPA":"September 30, 2021"}[ticker]
            check(marker in body and ticker+"U" in body and ticker in body and "separately trade" in body,ticker)
            print(ticker,body[body.index(marker)-45:body.index(marker)+130])
    commit(OUT/"分拆日期原件.json",records)


if __name__=="__main__":
    p.require_external_output(OUT)
    OUT.mkdir(parents=True,exist_ok=True)
    with p.external_output_lock(OUT/"run.lock"):
        run()
