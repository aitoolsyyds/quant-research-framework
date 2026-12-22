"""Independent comparison with vendor string prices at each exchange month end."""
from collections import Counter
import sys
from decimal import Decimal
from pathlib import Path
import numpy as np
import pyarrow as pa
import pyarrow.compute as pc
import pyarrow.parquet as pq
import 计划 as p
from month_scope import BASE,calendar
from daily_scope import check,pinned
from momentum_history import OUT,QUOTES
from roc_trial import commit


def verify(limit):
    p.verify_plan_files()
    source=p.load(p.PLAN/"公共输入候选索引.json")
    manifest=p.load(Path(source["price"]["path"]))
    raw=Path(manifest["source"]["path"])
    check(p.digest(raw)==p.load(QUOTES/"输入摘要.json")[str(raw)],raw)
    master=list(p.read_csv(pinned(manifest["source_master"])))
    ids={r["security_id"]:i for i,r in enumerate(master)}
    tickers=pa.array([r["ticker"] for r in master])
    axis=sorted(calendar())
    days=[d for d,n in zip(axis,axis[1:]) if d[:7]!=n[:7] and "2014-01"<=d[:7]<="2025-12"]
    check(len(days)==144,"calendar")
    locations=np.full((len(days),len(master)),-1,dtype=np.int64)
    data=np.empty((len(days),len(master)),dtype=object)
    offset=0
    dates=pa.array(days)
    for batch in pq.ParquetFile(raw).iter_batches(columns=["date","ticker","closeadj"],batch_size=262144):
        pos=pc.fill_null(pc.index_in(batch.column(0),value_set=dates),-1).to_numpy()
        keep=pos>=0
        filtered=batch.filter(pa.array(keep))
        sec=pc.fill_null(pc.index_in(filtered.column(1),value_set=tickers),-1).to_numpy()
        known=sec>=0
        i,j=pos[keep][known],sec[known]
        check((locations[i,j]==-1).all() and len(np.unique(i.astype(np.int64)*len(master)+j))==len(i),"duplicate")
        locations[i,j]=offset+np.flatnonzero(keep)[known]
        data[i,j]=filtered.column(2).to_numpy(zero_copy_only=False)[known]
        offset+=len(batch)
    counts=Counter()
    err=Decimal(0)
    coverage=[]
    expected=p.load(BASE/"月末范围.json")
    for i,day in enumerate(days[12:12+limit],12):
        month=day[:7]
        rec=p.load(OUT/(month+".json"))
        check(rec["endpoint_dates"]==days[i-12:i] and rec["binding"]==p.digest(OUT/"输入.json"),month)
        table=pq.read_table(pinned(rec))
        keys=pq.read_table(pinned(expected[month+"-month56-mvp"]))
        check(table.select(keys.column_names).equals(keys),month)
        j=np.array([ids[x] for x in keys["security_id"].to_pylist()])
        lines=locations[i-12:i,j].T
        check(np.array_equal(lines,table["source_row_ids"].combine_chunks().values.fill_null(-1).to_numpy().reshape(-1,12)),month)
        available=(lines>=0).all(axis=1)
        check(np.array_equal(available,table["modeled_return"].is_valid().to_numpy()),month)
        for col,val in zip(j,table["modeled_return"].to_pylist()):
            if val is None:
                continue
            answer=Decimal(data[i-1,col])/Decimal(data[i-12,col])-1
            diff=abs(answer-Decimal(str(val)))
            check(diff<=Decimal("1e-11")*max(1,abs(answer)),(month,col))
            err=max(err,diff)
        counts.update(table["numerical_status"].to_pylist())
        coverage.append(dict(month=month,keys=len(j),valid=int(available.sum()),missing=int((~available).sum())))
    if limit==132:
        check(dict(counts)==p.load(OUT/"汇总.json")["counts"],"summary")
    result=dict(counts=dict(counts),max_absolute_error=str(err),rows_read=offset,months=len(coverage),
                code=p.digest(Path(__file__)),strict_known_at_proven=False,coverage=coverage)
    commit(OUT/f"原始行情复核-{limit}.json",result)
    print(counts,err)


if __name__=="__main__":
    p.require_external_output(OUT)
    with p.external_output_lock(OUT/"run.lock"):
        verify(int(sys.argv[1]))

