"""Check source rows, timestamps, fiscal labels, exact arithmetic and target keys."""
from collections import Counter,defaultdict
from datetime import datetime
from fractions import Fraction
from pathlib import Path
import sys
import pyarrow.parquet as pq
import pandas as pd
import numpy as np
from daily_scope import check,pinned
from month_scope import BASE,calendar,TASKS
from gp_sources import FIELDS,STORE
from gp_history import OUT,SID
from roc_trial import commit
from t7_financial_reader import T7FinancialReader
import 计划 as plan


def verify(n):
    source=T7FinancialReader().path
    check(plan.digest(source)==plan.load(STORE/"输入.json")["files"][str(source)],source)
    view=pd.read_parquet(pinned(plan.load(STORE/"版本索引.json")["pins"]["财报版本"])).sort_values("ordinal")
    start=0
    axis=view.ordinal.to_numpy()
    for block in pq.ParquetFile(source).iter_batches(columns=FIELDS,batch_size=131072):
        end=start+len(block)
        sub=view.iloc[axis.searchsorted(start):axis.searchsorted(end)]
        orig=block.take((sub.ordinal-start).to_numpy()).to_pandas()
        check(orig.equals(sub[FIELDS].reset_index(drop=True)),start)
        start=end
    print("verified projections",len(view),flush=True)
    closes=calendar()
    grid=np.array(list(closes))
    modeled=np.array([c.isoformat() for c in closes.values()])[np.searchsorted(grid,view.date.to_numpy(),side="right")]
    check((view.modeled_utc==modeled).all(),"clock")
    byid={}
    rev=defaultdict(list)
    for v in view.itertuples(index=False):
        byid[v.ordinal]=v
        rev[v.security_id,v.dimension,v.reportperiod].append(v)
    plan_rows=plan.load(BASE/"月末范围.json")
    counts=Counter()
    coverage=[]
    for task in [r for r in plan.read_csv(TASKS) if r["mvp_source_id"]==SID][:n]:
        period=task["month"]
        ref=plan.load(OUT/(period+".json"))
        table=pq.read_table(pinned(ref))
        keys=pq.read_table(pinned(plan_rows[task["batch_id"]]))
        check(table.select(keys.column_names).cast(keys.schema,safe=True).equals(keys),period)
        local=Counter()
        for row in table.to_pylist():
            check(row["release_state"]=="HELD_CLOCK",period)
            local["keys"]+=1
            if row["notice_review"]:local["notice"]+=1
            if row["reason"]=="MODEL_ANCHOR_AFTER_CUTOFF":
                anchor=row["annual_anchor" if row["route"]=="ARY" else "quarter_anchor"]
                check(anchor>row["cutoff_utc"],anchor)
                local["late_anchor"]+=1
            if row["exact"] is None:
                check(row["modeled_ratio"] is None and row["numerical_state"]!="FINITE",row["security_id"])
                continue
            dim=row["route"]
            a=dim=="ARY"
            used=[byid[k] for k in row["annual_ordinals" if a else "quarter_ordinals"]]
            check(len(used)==(1 if a else 4),period)
            check(row["annual_anchor" if a else "quarter_anchor"]<=row["cutoff_utc"],period)
            for f in used:
                check(f.security_id==row["security_id"] and f.dimension==dim and f.modeled_utc<=row["cutoff_utc"],period)
                check(not any(z.date>f.date and z.modeled_utc<=row["cutoff_utc"] for z in rev[f.security_id,dim,f.reportperiod]),period)
            if a:
                gp=Fraction(f.gp) if f.gp else Fraction(f.revenue)-Fraction(f.cor)
            else:
                q=[int(x.fiscalperiod[:4])*4+int(x.fiscalperiod[-1]) for x in used]
                check(q==list(range(q[0],q[0]+4)),q)
                check(len({(int(x.reportperiod[5:7])-3*int(x.fiscalperiod[-1]))%12 for x in used})==1,q)
                gp=sum(Fraction(x.revenue)-Fraction(x.cor) for x in used)
            result=gp/Fraction(used[-1].assets)
            check(result==Fraction(row["exact"]) and float(result)==row["modeled_ratio"],row["security_id"])
            local[dim]+=1
        counts.update(local)
        coverage.append(dict(month=period,**{k:local[k] for k in ["keys","notice","late_anchor","ARY","ARQ"]}))
    if n==132:
        check(counts["keys"]==346942 and counts["ARY"]+counts["ARQ"]==plan.load(OUT/"汇总.json")["counts"]["VALUE"],"all")
    commit(OUT/f"原表核对-{n}.json",dict(totals=dict(counts),coverage=coverage,code=plan.digest(Path(__file__)),strict_known_at_proven=False))
    print(counts,flush=True)


if __name__=="__main__":
    plan.require_external_output(OUT)
    with plan.external_output_lock(OUT/"run.lock"):
        verify(int(sys.argv[1]))

