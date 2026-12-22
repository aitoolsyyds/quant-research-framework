"""Prove stable correction identity and repeatability against the archived raw response."""
import csv
import io
from zipfile import ZipFile
from pathlib import Path
import pandas as pd
import 计划 as p
from gp_corrections import OUT, GP
from gp_api_check import OUT as API
from daily_scope import check,pinned
from roc_trial import commit


def patch(frame,r):
    mask=(frame.security_id==r.security_id)&(frame.dimension==r.dimension)&(frame.date==r.filing_date)&(
        frame.reportperiod==r.reportperiod)&(frame.ordinal==r.ordinal)
    check(mask.sum()==1,"identity")
    amount=int(frame.loc[mask,r.field].item())
    check(amount in (r.expected_value,r.correct_value),"unknown source revision")
    result=frame.copy()
    result.loc[mask,r.field]=str(r.correct_value)
    return result


def run():
    meta=p.load(OUT/"更正索引.json")
    correction=pd.read_parquet(pinned(meta["correction"]))
    r=correction.iloc[0]
    raw=pinned(dict(path=API/"fundamentals.zip",sha256=p.load(API/"财报API取回.json")["sha256"]))
    with ZipFile(raw) as archive,archive.open("fundamentals.csv") as stream:
        row=next(v for i,v in enumerate(csv.DictReader(io.TextIOWrapper(stream,encoding="utf8"))) if i==r.ordinal)
    frame=pd.read_parquet(pinned(dict(path=GP.parent/"财报快照影响-v1/API财报行.parquet",sha256=r.source_sha256)))
    original=frame[frame.ordinal==r.ordinal].iloc[0]
    check(all(row[c]==original[c] for c in ("ticker","date","dimension","reportperiod","assets","gp")),"source")
    result=patch(frame,r)
    check((frame!=result).sum().sum()==1 and result.equals(patch(result,r)),"replay")
    bad=result.copy()
    bad.loc[bad.ordinal==r.ordinal,"assets"]="1"
    for test in [bad,frame.iloc[:0],pd.concat([frame,frame])]:
        try:
            patch(test,r)
        except ValueError:
            continue
        raise ValueError("failure not detected")
    report=dict(code=p.digest(Path(__file__)),raw=p.digest(raw),zero_based_data_row=int(r.ordinal),
                source_ticker=row["ticker"],index=p.digest(OUT/"更正索引.json"),changed_cells=1,
                duplicate_missing_drift_rejected=True,idempotent=True,cloud_applied=False)
    commit(OUT/"原始行复核.json",report)
    print(report)


if __name__=="__main__":
    p.require_external_output(OUT)
    with p.external_output_lock(OUT/"run.lock"):
        run()
