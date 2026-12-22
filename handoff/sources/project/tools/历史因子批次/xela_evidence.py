"""Pin QPAC/XELA SEC evidence under an isolated T7 directory."""
from pathlib import Path
from zipfile import ZipFile
from time import sleep
import json
from urllib.request import urlopen,Request
from unit_primary import RAW,body,INDEX
from daily_scope import check
from roc_trial import commit
import 计划 as p

OUT=INDEX/"QPAC-XELA-v1"
ACCS=["0001213900-16-011905","0001213900-17-001994","0001104659-17-045583",
      "0001104659-17-045584","0001047469-18-001782"]


def run():
    book=RAW/"submissions.zip"
    sha=p.digest(book)
    check(sha==p.load(Path(str(book)+".meta.json"))["sha256"],book)
    with ZipFile(book) as z:
        data=json.loads(z.read("CIK0001620179.json"))
    a=data["filings"]["recent"]
    docs={}
    for acc in ACCS:
        i=a["accessionNumber"].index(acc)
        url=f'https://www.sec.gov/Archives/edgar/data/1620179/{acc.replace("-","")}/{a["primaryDocument"][i]}'
        path=OUT/(acc+".html")
        p.require_external_output(path)
        if not path.exists():
            sleep(.45)
            with urlopen(Request(url,headers={"User-Agent":"Quant research contact contact.invalid"}),timeout=30) as resp:
                check(resp.status==200 and resp.geturl()==url,url)
                raw=resp.read()
            check(len(raw)>2000 and b"undeclared automated" not in raw.lower(),acc)
            with p.TemporaryDirectory(dir=OUT) as tmp:
                draft=Path(tmp)/path.name
                draft.write_bytes(raw)
                draft.rename(path)
        docs[acc]=dict(path=str(path),sha256=p.digest(path),form=a["form"][i],accepted=a["acceptanceDateTime"][i],url=url)
        print(acc,docs[acc]["accepted"])
    commit(OUT/"原件.json",dict(book=sha,cik="0001620179",former=data["formerNames"],docs=docs))


if __name__=="__main__":
    p.require_external_output(OUT)
    OUT.mkdir(parents=True,exist_ok=True)
    with p.external_output_lock(OUT/"run.lock"):
        run()
