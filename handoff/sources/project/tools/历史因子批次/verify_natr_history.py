from collections import Counter
from pathlib import Path
import gzip
import json
import shutil
import pandas as pd
import pyarrow.parquet as pq
from natr_history import BASE, ROOT, PROFILES, FROZEN
import 计划 as p
from daily_scope import pinned, check
from roc_trial import commit


def verify():
    p.verify_plan_files()
    paths=p.load(p.PLAN/"公共输入候选索引.json")
    master=pd.read_csv(paths["security"]["path"],dtype=str,keep_default_na=False).set_index("security_id")
    first=master.firstpricedate
    check(first.index.is_unique, "master")
    days=[r["trade_date"] for r in p.read_csv(p.PLAN/"交易日.csv")]
    rows=[]
    old=BASE/"C_递归77桶00实际演算_v97/run1"
    matched=Counter()
    snapshots={}
    for version,(seed,_,_) in PROFILES.items():
        base=ROOT/version
        summary=p.load(base/"汇总.json")
        binding=p.load(base/"输入.json")
        sha=p.digest(base/"输入.json")
        snapshots[version]=p.digest(base/"汇总.json")
        for item in summary["months"]:
            check(item["binding"]==sha, "binding")
            file=pinned(item)
            key=pinned(binding["keys"][file.stem])
            keys=pq.read_table(key)
            tab=pq.read_table(file)
            for name in keys.column_names:
                if name!="formula_version":
                    check(keys[name].equals(tab[name]), (file,name))
            df=tab.to_pandas()
            check(df.formula_version.eq(version).all() and df.seed_date.eq(seed).all(),file)
            check(df.release_state.eq("HELD_CLOCK").all() and not df.strict_known_at_proven.any(),file)
            check(set(df.observation_date)=={d for d in days if d.startswith(file.stem)},file)
            valid=df.numerical_status.eq("VALID")
            check((df.modeled_natr_pct.notna()==valid).all(),file)
            gap=df.numerical_status.eq("MISSING_SEED")
            later=df.security_id.map(first)>seed
            check((df.loc[gap,"first_missing_day"]==seed).all(),file)
            if file.stem=="2020-12":
                endpoint=df[df.observation_date=="2020-12-31"].set_index("security_id")
                for f in old.glob("*.jsonl.gz"):
                    with gzip.open(f) as stream:
                        rec,=[json.loads(line) for line in stream if b'"TALIB::NATR"' in line]
                    check(rec["project_version"]==version and rec["period_id"]=="2020-12-31",f)
                    x=endpoint.loc[rec["security_id"],"modeled_natr_pct"]
                    check((pd.isna(x) and rec["raw"] is None) or x==rec["raw"],f)
                    matched[rec["status"]]+=1
            rows.append(dict(month=file.stem,version=version,keys=len(df),valid=int(valid.sum()),
                later_start=int((gap&later).sum()),other_seed_missing=int((gap&~later).sum()),
                warmup=int(df.numerical_status.eq("WARMUP").sum()),
                broken=int(df.numerical_status.eq("BROKEN_PREFIX").sum())))
    check(len(set(r["month"] for r in rows))==len(rows)==132 and sum(matched.values())==40,"coverage")
    totals={k:sum(r[k] for r in rows) for k in list(rows[0])[2:]}
    check(totals["keys"]==7265747==sum(list(totals.values())[1:]),totals)
    rows.sort(key=lambda r:r["month"])
    path=ROOT/"版本覆盖.csv"
    p.require_external_output(path)
    if not path.exists():
        p.put_csv(path,rows)
    check(list(p.read_csv(path))==[{k:str(v) for k,v in r.items()} for r in rows],path)
    report=dict(totals=totals,old_bucket00=dict(matched),snapshots=snapshots,coverage=p.digest(path),
                strict_known_at_proven=False,verification=p.digest(Path(__file__)))
    commit(ROOT/"全期模型复核.json",report)
    for name in ("natr_history.py","verify_natr_history.py","price_grid.py","daily_keys.py","daily_scope.py","quote_audit.py","计划.py","roc_trial.py"):
        src=Path(__file__).parent/name
        dest=ROOT/"程序版本"/name
        dest.parent.mkdir(exist_ok=True)
        if not dest.exists():shutil.copy2(src,dest)
        check(p.digest(dest)==p.digest(src),dest)
    print(report)


if __name__=="__main__":
    p.require_external_output(ROOT)
    with p.external_output_lock(ROOT/"verify.lock"):
        verify()

