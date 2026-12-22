"""Apply SEC separation evidence as an audit dimension, never as a retroactive signal."""
from pathlib import Path
import pandas as pd
import pyarrow as pa
from unit_primary import OUT,body,INDEX
from daily_scope import pinned,check
from month_scope import publish,calendar
from roc_trial import commit
import 计划 as p

# Each fragment is constrained to the security and form reviewed, not just a date.
RULES={
"0001144204-17-041720":("CNAC","commencing on August 10, 2017","2017-08-10"),
"0001144204-17-065338":("LACQ","commencing on December 28, 2017","2017-12-28"),
"0001213900-18-003754":("HYAC","warrants began trading on the NASDAQ Capital Market on November 17, 2017","2017-11-17"),
"0001144204-16-121049":("MIII","commencing on August 29, 2016","2016-08-29"),
"0001654954-18-003022":("BRPA","Commencing on December 1, 2017, the underlying shares","2017-12-01"),
"0001213900-17-013530":("STNL","commencing on December 22, 2017","2017-12-22"),
"0000914760-14-000005":("LEVY","commencing on January 6, 2014","2014-01-06"),
"0001104659-17-014051":("GSHT","commencing on March 6, 2017","2017-03-06")}


def run():
    receipts=p.load(INDEX/"汇总.json")
    events=pd.read_parquet(pinned(receipts["事件来源"]))
    candidate=p.load(OUT/"候选申报.json")
    sessions=calendar()
    records=[]
    for rec in candidate["records"]:
        if rec["acc"] not in RULES:
            continue
        symbol,marker,day=RULES[rec["acc"]]
        doc=body(pinned(rec))
        check(symbol in doc and marker in doc and day in sessions,rec["acc"])
        event=events[events.security_id==rec["security_id"]]
        check(len(event)==1 and event.contraticker.item()==symbol+"U",symbol)
        records.append(dict(**rec,ordinary_symbol=symbol,vendor_day=event.date.item(),sec_day=day,
            effective_before_vendor=day<event.date.item(),statement=marker))
    dates=pd.DataFrame(records)
    check(len(dates)==8 and dates.security_id.is_unique,"dates")
    data=pd.read_parquet(pinned(receipts["窗口待核"]))
    data=data[data.numeric].merge(dates[["security_id","sec_day","accepted","acc"]],how="left",on="security_id",validate="m:1")
    data["assessment"]="UNRESOLVED"
    known=data.sec_day.notna()
    data.loc[known & (data.start>=data.sec_day.fillna("9999")),"assessment"]="START_ON_OR_AFTER"
    data.loc[known & (data.start<data.sec_day.fillna("")),"assessment"]="START_BEFORE"
    close=pd.to_datetime(data.observation_date.map(sessions),utc=True)
    data["filing_by_observation_close"]=known & (pd.to_datetime(data.accepted,utc=True)<=close)
    natr=data[data.source=="TALIB::NATR"]
    check(len(natr)==12783,"NATR")
    print(natr.groupby(["assessment","filing_by_observation_close"]).size())
    print(data.groupby(["source","assessment"]).size())
    result=dict(code=p.digest(Path(__file__)),inputs=p.digest(OUT/"候选申报.json"),windows=p.digest(INDEX/"汇总.json"),
        dates=publish(OUT/"日期冲突.parquet",pa.Table.from_pandas(dates,preserve_index=False)),
        exposure=publish(OUT/"窗口复核.parquet",pa.Table.from_pandas(data,preserve_index=False)),
        strict_known_at_proven=False)
    commit(OUT/"日期复核.json",result)


if __name__=="__main__":
    p.require_external_output(OUT)
    with p.external_output_lock(OUT/"run.lock"):
        run()
