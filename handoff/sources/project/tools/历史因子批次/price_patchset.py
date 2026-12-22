"""Deduplicate ROC endpoint evidence. Never blend SPAC units and ordinary shares."""
from pathlib import Path
import pandas as pd
import pyarrow as pa
from gp_api_check import OUT as API
from daily_scope import check,pinned
from month_scope import publish
from roc_trial import commit
import 计划 as p

OUT=API/"行情差异-v1"


def run():
    proof=p.load(API/"旧包与API端点对照.json")
    meta=p.load(API/"API全历史核对.json")
    files=[pinned(dict(path=API/name,sha256=sha)) for name,sha in meta["sha256"].items()]
    source=pinned(dict(path=API/"可补端点对照.parquet",sha256=proof["file_sha"]))
    data=pd.read_parquet(source)
    check(data.ticker.value_counts().to_dict()==proof["by_symbol"],"universe")
    actions=pd.read_csv(API/"actions.zip",dtype=str,keep_default_na=False)
    refs=[]
    for ticker in ("VESI","EVRL","OABI"):
        ev=actions[(actions.ticker==ticker)&(actions.action=="spacunitseparation")]
        check(len(ev)==1,ticker)
        day=ev.date.item()
        changes=actions[(actions.date==day)&(actions.ticker==ticker)&(actions.action=="tickerchangeto")]
        refs.append(dict(ticker=ticker,separation=day,unit=ev.contraticker.item(),share=changes.contraticker.item()))
    data=data.merge(pd.DataFrame(refs),how="left",on="ticker",validate="m:1")
    parts=[]
    for leg,day in [("lag","lag_day"),("current","observation_date")]:
        f=data[["security_id","ticker","separation","share","unit"]].copy()
        f["day"]=data[day]
        f["old"]=data["old_"+leg].fillna("").astype(str)
        f["new"]=data["new_"+leg].astype(str)
        f["equal"]=data["match_"+leg]
        parts.append(f)
    rows=pd.concat(parts).drop_duplicates()
    check(not rows.duplicated(["security_id","day"]).any(),"conflicting values")
    rows["operation"]="HOLD_UNIT"
    rows.loc[rows.day>=rows.separation.fillna("9999"),"operation"]="ALIAS_REVIEW_ONLY"
    fig=rows[(rows.ticker=="FIGR") & (rows.day=="2025-09-11")]
    check(len(fig)==1 and float(fig.new.item())==31.11 and not fig.equal.item(),"FIGR")
    rows.loc[rows.ticker=="FIGR","operation"]="KEEP"
    rows.loc[(rows.ticker=="FIGR")&(rows.day=="2025-09-11"),"operation"]="INSERT_IF_ABSENT"
    check((~rows.equal).sum()==1,"other price mismatch")
    rows["eligible_for_ranking"]=False
    result=dict(inputs={str(f):p.digest(f) for f in [source,Path(__file__),*files]},
        independent_price_reference="https://ca.finance.yahoo.com/quote/FIGR/history/",
        day="2025-09-11",close_usd="31.11",events=refs,
        operations=rows.operation.value_counts().to_dict(),cloud_applied=False,
        quotes=publish(OUT/"逐端点处理.parquet",pa.Table.from_pandas(rows,preserve_index=False)))
    commit(OUT/"汇总.json",result)
    print(result["operations"])


if __name__=="__main__":
    p.require_external_output(OUT)
    OUT.mkdir(parents=True,exist_ok=True)
    with p.external_output_lock(OUT/"run.lock"):
        run()
