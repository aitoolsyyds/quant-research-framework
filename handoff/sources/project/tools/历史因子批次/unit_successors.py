"""Recover predecessor filings by accession rather than current issuer name."""
import json
from zipfile import ZipFile
from unit_primary import OUT,RAW,fetch,body,p,check,commit
from pathlib import Path

TARGETS={
    "0001690080":["0001213900-17-006844","0001213900-18-003632","0001213900-20-008783"],
    "0001703785":["0001213900-17-008670","0001193125-22-314836"],
    "0001949543":[]}


def run():
    book=RAW/"submissions.zip"
    sha=p.digest(book)
    check(sha==p.load(Path(str(book)+".meta.json"))["sha256"],book)
    records={}
    with ZipFile(book) as z:
        for cik,accs in TARGETS.items():
            data=json.loads(z.read("CIK"+cik+".json"))
            a=data["filings"]["recent"]
            if not accs:
                accs=[acc for i,acc in enumerate(a["accessionNumber"]) if a["form"][i]=="8-K12B"
                      and "2022-12-28"<=a["filingDate"][i]<="2023-01-06"]
                check(len(accs)>0,"new registrant")
            for acc in accs:
                i=a["accessionNumber"].index(acc)
                url=f'https://www.sec.gov/Archives/edgar/data/{int(cik)}/{acc.replace("-","")}/{a["primaryDocument"][i]}'
                path=fetch(url,acc)
                records[acc]=dict(path=str(path),sha256=p.digest(path),url=url,cik=cik,form=a["form"][i],
                    acceptance=a["acceptanceDateTime"][i],names=data["formerNames"])
                print(acc,a["form"][i],a["filingDate"][i])
    commit(OUT/"前身申报.json",dict(source=sha,records=records))


if __name__=="__main__":
    p.require_external_output(OUT)
    with p.external_output_lock(OUT/"run.lock"):
        run()
