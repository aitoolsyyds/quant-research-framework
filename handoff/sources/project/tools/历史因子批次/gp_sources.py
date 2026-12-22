"""Project direct ARQ / ARY history without overwriting any vintage."""
from pathlib import Path
import numpy as np
import pandas as pd
import pyarrow as pa
import pyarrow.parquet as pq
import 计划 as plan
from daily_scope import check,pinned
from month_scope import BASE,CAL,ROSTER,TASKS,calendar,publish
from roc_trial import commit
from t7_financial_reader import T7FinancialReader, READER

STORE=plan.LIBRARY/"公共输入/财报/毛利资产-v1"
FIELDS=["ticker","dimension","calendardate","date","reportperiod","fiscalperiod","lastupdated","revenue","cor","gp","assets"]


def prepare():
    plan.verify_plan_files()
    reader=T7FinancialReader()
    reader._verify_source()
    meta=plan.load(BASE/"输入.json")
    check(plan.digest(ROSTER)==meta["roster"] and plan.digest(CAL)==meta["calendar"],"monthly source drift")
    data=plan.load(plan.INTERFACE)["datasets"]
    files=[reader.path,READER,Path(__file__),Path(__file__).with_name("t7_financial_reader.py"),
           CAL,BASE/"月末范围.json",TASKS,plan.INTERFACE]
    for k in ("security_master","financial_reliability_notices","KHC_asset_version_overlay"):
        f=Path(data[k])
        check(f.is_absolute() and f.is_file(),f)
        files.append(f)
    pins={str(f):plan.digest(f) for f in files}
    commit(STORE/"输入.json",dict(files=pins,columns=FIELDS,source_rows=reader.source_meta["rows"],
        strict_known_at_proven=False,clock="first XNAS close strictly after filing date"))
    scope=plan.load(BASE/"月末范围.json")
    ids=set()
    for k,r in scope.items():
        if k.endswith("-fiscal-mvp"):
            ids.update(pq.read_table(pinned(r),columns=["security_id"])["security_id"].to_pylist())
    master=reader.master.loc[reader.master.security_id.isin(ids),["security_id","ticker","currency"]]
    check(master.ticker.is_unique and master.security_id.is_unique and set(master.security_id)==ids,"identity")
    sessions=calendar()
    days=np.asarray(list(sessions))
    clocks=np.array([s.isoformat() for s in sessions.values()]+[""],dtype=object)
    parts=[]
    offset=0
    for group,batch in enumerate(pq.ParquetFile(reader.path).iter_batches(columns=FIELDS,batch_size=131072)):
        df=batch.to_pandas()
        df["ordinal"]=np.arange(offset,offset+len(df))
        offset+=len(df)
        df=df[df.dimension.isin(["ARY","ARQ"]) & df.ticker.isin(master.ticker)]
        if df.empty:
            continue
        parts.append(df.merge(master,on="ticker",validate="m:1"))
    check(offset==reader.source_meta["rows"],"raw rows")
    df=pd.concat(parts,ignore_index=True)
    check(df.ordinal.is_unique,"duplicate source row")
    valid=df.date.str.fullmatch(r"\d{4}-\d{2}-\d{2}").fillna(False)
    df["modeled_utc"]=clocks[days.searchsorted(df.date.fillna("").to_numpy(),side="right")]
    df.loc[~valid,"modeled_utc"]=""
    df["same_day_tie"]=df.duplicated(["security_id","dimension","reportperiod","date"],keep=False)
    df["multiple_versions"]=df.duplicated(["security_id","dimension","reportperiod"],keep=False)
    df.sort_values(["security_id","dimension","reportperiod","date","ordinal"],inplace=True)
    flags=reader.notices.copy()
    flags["security_id"]="SHARADAR:"+flags.permaticker.astype(str)
    flags=flags[flags.security_id.isin(ids)]
    refs={}
    for name,frame in (("财报版本",df),("证券",master),("可靠性通知",flags)):
        refs[name]=publish(STORE/(name+".parquet"),pa.Table.from_pandas(frame,preserve_index=False))
    check(all(plan.digest(Path(f))==h for f,h in pins.items()),"input changed")
    report=dict(targets=len(ids),direct_targets=df.security_id.nunique(),
                dimensions=df.dimension.value_counts().to_dict(),same_day_rows=int(df.same_day_tie.sum()),
                multiple_version_rows=int(df.multiple_versions.sum()),unclocked=int(df.modeled_utc.eq("").sum()),
                pins=refs,inputs=plan.digest(STORE/"输入.json"),strict_known_at_proven=False)
    commit(STORE/"版本索引.json",report)
    print({k:v for k,v in report.items() if k!="pins"})


if __name__=="__main__":
    plan.require_external_output(STORE)
    STORE.mkdir(parents=True,exist_ok=True)
    with plan.external_output_lock(STORE/"run.lock"):
        prepare()

