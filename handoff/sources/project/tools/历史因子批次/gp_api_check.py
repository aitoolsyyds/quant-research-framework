"""Compare direct historical financial gaps to a full vendor export by permanent ID."""
import zipfile
from pathlib import Path
import pandas as pd
import pyarrow as pa
import pyarrow.csv as csv
import pyarrow.parquet as pq
import 计划 as p
from daily_scope import check,pinned
from gp_history import OUT as GP
from gp_sources import STORE,FIELDS
from month_scope import publish
from roc_trial import commit

OUT=p.LIBRARY/"公共输入/Sharadar-API核对/20261212"


def compare():
    meta=p.load(OUT/"财报API取回.json")
    source=pinned(dict(path=OUT/"fundamentals.zip",sha256=meta["sha256"]))
    tick=pinned(dict(path=OUT/"tickers.zip",sha256=p.load(OUT/"API全历史核对.json")["sha256"]["tickers.zip"]))
    names=pd.read_csv(tick,usecols=["table","permaticker","ticker"],dtype=str,keep_default_na=False)
    names["security_id"]="SHARADAR:"+names.permaticker
    ids=names[names.table=="fundamentals"][["security_id","ticker"]]
    check(ids.security_id.is_unique and ids.ticker.is_unique,"identity collision")
    master=pq.read_table(STORE/"证券.parquet").to_pandas().rename(columns={"ticker":"old_symbol"})
    current=master.merge(ids,on="security_id",how="left",validate="1:1")
    gaps=[]
    for r in p.load(GP/"汇总.json")["months"]:
        t=pq.ParquetFile(pinned(r)).read(columns=["security_id","observation_date","reason"]).to_pandas()
        gaps.append(t[t.reason=="NO_DIRECT_NATIVE_SOURCE"])
    gap=pd.concat(gaps).merge(current,on="security_id",how="left",validate="m:1")
    check(len(gap)==6606 and gap.security_id.nunique()==143,"gap axis")
    symbols=set(current.ticker.dropna())
    parts=[]
    count=0
    with zipfile.ZipFile(source) as z,z.open("fundamentals.csv") as stream:
        batches=csv.open_csv(stream,read_options=csv.ReadOptions(block_size=8388608),
            convert_options=csv.ConvertOptions(include_columns=FIELDS,column_types={k:pa.string() for k in FIELDS}))
        for b in batches:
            df=b.to_pandas()
            df["api_ordinal"]=range(count,count+len(df))
            count+=len(df)
            parts.append(df[df.dimension.isin(["ARY","ARQ"]) & df.ticker.isin(symbols) & (df.date<="2025-12-31")].copy())
    live=pd.concat(parts).merge(ids,on="ticker",validate="m:1")
    print("rows",count,len(live))
    original=pq.read_table(STORE/"财报版本.parquet").to_pandas()
    original=original[original.date<="2025-12-31"]
    key=["security_id","dimension","date","reportperiod","calendardate","fiscalperiod","revenue","cor","gp","assets"]
    diff=live.groupby(key,dropna=False).size().rename("api").to_frame().join(
        original.groupby(key,dropna=False).size().rename("local"),how="outer").fillna(0).astype(int)
    delta=diff[diff.api!=diff.local].reset_index()
    first=live[live.date.str.fullmatch(r"\d{4}-\d{2}-\d{2}")].groupby("security_id").date.min()
    gap["first_api_date"]=gap.security_id.map(first)
    gap["state"]="NO_FUNDAMENTALS_ID"
    gap.loc[gap.ticker.notna(),"state"]="NO_ARQ_ARY_BY_2025"
    found=gap.first_api_date.notna()
    gap.loc[found,"state"]="AFTER_OBSERVATION"
    gap.loc[found & (gap.first_api_date.fillna("")<=gap.observation_date),"state"]="REVIEW_AVAILABLE_DATE"
    result=dict(api_rows=count,api_selected=len(live),local_selected=len(original),
        api_extra=int((diff.api-diff.local).clip(lower=0).sum()),local_extra=int((diff.local-diff.api).clip(lower=0).sum()),
        by_state=gap.state.value_counts().to_dict(),securities=gap.groupby("state").security_id.nunique().to_dict(),
        hashes={str(x):p.digest(x) for x in [source,tick,STORE/"财报版本.parquet",STORE/"证券.parquet",GP/"汇总.json",Path(__file__)]},
        strict_known_at_proven=False)
    print(result["by_state"],result["securities"],result["api_extra"],result["local_extra"])
    for label,df in [("财报缺口",gap),("财报版本差异",delta)]:
        result[label]=publish(OUT/(label+".parquet"),pa.Table.from_pandas(df,preserve_index=False))
    commit(OUT/"财报全历史对照.json",result)


if __name__=="__main__":
    p.require_external_output(OUT)
    with p.external_output_lock(OUT/"financial.lock"):
        compare()
