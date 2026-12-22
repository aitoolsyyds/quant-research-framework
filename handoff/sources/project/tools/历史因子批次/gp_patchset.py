"""Build conditional operations against the two named snapshot versions only."""
import pandas as pd
import pyarrow as pa
import pyarrow.parquet as pq
from gp_delta_filings import OUT, ROOT, API, p, pinned, publish, commit, check, Path
from t7_financial_reader import T7FinancialReader


def run():
    a=pd.read_parquet(pinned(p.load(OUT/"汇总.json")["rows"]))
    check(a.state.eq("MATCHED_USD_FIELDS").all(),"incomplete checks")
    meta=p.load(ROOT/"更正索引.json")
    raw=T7FinancialReader().path
    check(p.digest(raw)==meta["source"],"old archive")
    src=API/"fundamentals.zip"
    check(p.digest(src)==p.load(ROOT/"原始行复核.json")["raw"],"new archive")
    cols=["dimension","reportperiod","date","assets","revenue","cor","gp"]
    d=a.rename(columns={"filing_date":"date"})[cols].astype(str)
    hits=[]
    for b in pq.ParquetFile(raw).iter_batches(columns=cols+["ticker"],batch_size=131072):
        t=b.to_pandas()
        hits.append(t[t.date.isin(d.date)].merge(d,on=cols))
    matches=pd.concat(hits)
    check(matches.ticker.tolist()==["SPDC"],"unexpected same values")
    key=["security_id","dimension","filing_date","reportperiod"]
    check(not a.duplicated(key).any(),"duplicate key")
    a["operation"]=a.action.map({"API_ADDITION":"INSERT_IF_ABSENT","RETAIN_LOCAL":"PRESERVE_IF_PRESENT"})
    check(a.operation.notna().all(),"operation")
    a["unit"]="USD"
    a["state"]="SOURCE_VERIFIED_ONLY"
    a["eligible_for_ranking"]=False
    a=a.drop(columns=["action","release"])
    correction=pd.read_parquet(pinned(meta["correction"]))
    held=pd.read_parquet(pinned(meta["held"]))
    check(len(correction)==1 and len(held)==3,"exceptions")
    report=dict(source_versions={"local":p.digest(raw),"vendor":p.digest(src)},
        code=p.digest(Path(__file__)),references={str(f):p.digest(f) for f in
        (ROOT/"原始行复核.json",ROOT/"更正索引.json",OUT/"汇总.json")},
        snapshot_rows=publish(OUT/"财报补入与保留.parquet",pa.Table.from_pandas(a,preserve_index=False)),
        correction=meta["correction"],quarantine=meta["held"],
        operations=a.operation.value_counts().to_dict(),cloud_applied=False)
    commit(OUT/"差异处理清单.json",report)
    print(report["operations"])


if __name__=="__main__":
    p.require_external_output(OUT)
    with p.external_output_lock(OUT/"run.lock"):
        run()
